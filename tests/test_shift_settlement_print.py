"""Early payments are annotations on the monthly ledger and receipts on the saved calculation."""

import pytest
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts

from rag_catalog.ui.shift_pay_reports import render, settlement_status

MONTH = "2024-10"
EMPLOYEE = "driver"
CUTOFF = "2024-10-11"
PAID = "2024-10-12"


def _record(service, scope, channel, amount):
    preview = service.settlement_preview(*scope, EMPLOYEE, CUTOFF)
    return service.record_settlement(*scope, EMPLOYEE, CUTOFF, PAID, amount, channel=channel,
                                     expected=preview["expected"], receipt_key=channel, basis="Документ <5>")


def test_monthly_print_distinguishes_cash_and_card_without_deducting_twice(payroll):
    _, service, tokens = payroll
    scope = tokens["cloud"], "default", MONTH
    service.add_item(*scope, EMPLOYEE, "bonus", 2000, "test")
    _record(service, scope, "card", "1500.50")
    _record(service, scope, "cash", "99.25")
    sheet = service.sheet(*scope)
    sheet["settlements"].extend([dict(sheet["settlements"][0], cents=12345, voided=True),
                                 dict(sheet["settlements"][0], employee="both", cents=87654)])
    person = sheet["people"][EMPLOYEE]
    assert person["due"] == 40025 and person["early_paid"] == 159975
    assert settlement_status(person) == "К доплате"
    for employee in (None, EMPLOYEE):
        doc = render(sheet, "Тест", MONTH, employee=employee)
        assert "Досрочно выплачено" in doc
        assert "12.10.2024 — 1500.50 ₽ на карту" in doc and "12.10.2024 — 99.25 ₽ наличными" in doc
        assert "123.45" not in doc and "876.54" not in doc and "Документ" not in doc
        assert "400.25" in doc
    assert "<tr><td>К доплате</td><td></td><td>400.25</td></tr>" in doc


def test_early_payment_state_including_card_only():
    p = dict(early_paid=10000, paid=0, returned=0, due=0, debt=0)
    assert settlement_status(p) == "Рассчитан досрочно"
    assert settlement_status(dict(p, due=1)) == "К доплате"
    assert settlement_status(dict(p, debt=1)) == "Долг сотрудника"
    assert settlement_status(dict(p, due=None)) == "Не рассчитано"
    assert settlement_status(dict(p, early_paid=0)) == "Нет остатка"


def test_cutoff_preview_and_archived_slip_have_distinct_balances(payroll):
    _, service, tokens = payroll
    scope = tokens["cloud"], "default", MONTH
    service.add_item(*scope, EMPLOYEE, "bonus", 2000, "test")
    sheet = service.settlement_preview(*scope, EMPLOYEE, CUTOFF)
    sheet["people"][EMPLOYEE]["pay_date"] = "2024-11-25"
    sheet.update(cutoff=CUTOFF, pending_count=2, later_count=3, later_paid=30000)

    def slip():
        return render(sheet, "Компания <тест>", MONTH, employee=EMPLOYEE)

    preview = slip()
    assert "<h2>Расчёт при увольнении</h2>" in preview and "С 01.10.2024 по 11.10.2024 включительно" in preview
    assert "25.11.2024" not in preview and "Предварительный расчёт" in preview
    assert "Неподтверждённые смены за период исключены (2)" in preview
    assert "Смены после даты увольнения исключены (3)" in preview
    assert "учтено 300.00 ₽ выплат после даты увольнения" in preview
    assert "К выдаче" in preview and "Выплачено при увольнении" not in preview
    key = _record(service, scope, "card", "1500.50")
    sheet = service.saved_settlement(*scope, key)
    archive = slip()
    assert "Архив расчёта" in archive and "Предварительный расчёт" not in archive
    assert "Выплачено при увольнении" in archive and "12.10.2024 · на карту · Документ &lt;5&gt;" in archive
    assert "Компания &lt;тест&gt;" in archive and "<5>" not in archive
    assert "К выдаче" not in archive and "К доплате" not in archive
    assert "<tr><td>Остаток после выплаты</td><td></td><td>499.50</td></tr>" in archive
    service.stop_item(*scope, sheet["payment"]["item_id"])
    sheet = service.saved_settlement(*scope, key)
    voided = slip()
    assert "Запись выплаты отменена" in voided and "Выплачено при увольнении" not in voided
    assert "Остаток после выплаты" not in voided and "К выдаче" not in voided
    key = _record(service, scope, "cash", 2000)
    sheet = service.saved_settlement(*scope, key)
    assert "наличными" in slip() and "Остаток после выплаты</td><td></td><td>0.00" in slip()
    monthly = service.sheet(*scope)
    monthly["people"][EMPLOYEE]["pay_date"] = "2024-11-25"
    for employee in (None, EMPLOYEE):
        doc = render(monthly, "Тест", MONTH, employee=employee)
        assert ("Выплачено" if employee is None else "Рассчитан досрочно") in doc
        assert "25.11.2024" not in doc and "1500.50" not in doc
    sheet["payment"]["employee"] = "both"
    with pytest.raises(ValueError, match="этого сотрудника"):
        slip()
