"""Dated employee settlements must reconcile with the ordinary monthly ledgers."""

import json
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from test_shift_pay_import import export
from test_shift_pay_import import team as team
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts
from test_shift_roles import data

from rag_catalog.core.shift_payroll import statement_changes

MONTH = "2024-10"
CUTOFF = "2024-10-12"
PAID_ON = "2024-10-13"


def _shift(payroll, day, *, hours=8, employee="driver", approved=True):
    journal, _, tokens = payroll
    dispatch = tokens["dispatch"]
    row = journal.save(dispatch, dict(data(), employee=employee, work_date=day, hours=hours))
    if approved:
        journal.transition(dispatch, row["id"], row["revision"], "approved")


def _pay(service, args, preview, amount, *, channel="cash", paid_on=PAID_ON, key=None):
    return service.record_settlement(*args, paid_on, amount, channel=channel, receipt_key=key or uuid4().hex,
                                     expected=preview["expected"], basis="Расходный документ № 7")


def test_preview_is_personal_and_inclusive_with_full_month_norm_and_all_booked_amounts(payroll):
    _, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    service.set_salary(*period, "driver", 40000)
    service.set_norm(*period, [480] * 20 + [0] * 11, revision=None)
    _shift(payroll, "2024-10-01")
    _shift(payroll, "2024-10-08", approved=False)
    _shift(payroll, CUTOFF, hours=4)
    _shift(payroll, "2024-10-14")
    _shift(payroll, "2024-10-03", employee="both")
    service.add_item(*period, "both", "bonus", 400, "Чужая операция")
    service.add_item(*period, "driver", "bonus", 1000, "Приказ")
    service.add_item(*period, "driver", "union", None, "Взнос", consent=True, percent=1)
    service.add_item(*period, "driver", "deduction", 200, "Удержание")
    service.record_advance(*period[:2], "driver", "2024-10-25", 500, day=25, channel="advance", receipt_key="a")
    before = service.sheet(*period)
    service.record_cash(*period, "driver", "2024-10-30", 600, expected=before["snapshot"]["driver"], receipt_key="b")
    month = service.sheet(*period)
    service.prepare_statement(*period, -1, expected=month["snapshot"], previous=None)
    preview = service.settlement_preview(*args)
    assert preview["cutoff"] == CUTOFF
    assert set(preview["people"]) == {"driver"}
    encoded = json.dumps(preview, ensure_ascii=False)
    assert "Чужая операция" not in encoded and '"both"' not in encoded
    assert (preview["pending_count"], preview["later_count"], preview["later_paid"]) == (1, 1, 110000)
    person = preview["people"]["driver"]
    assert (person["minutes"], person["base"], person["gross"]) == (720, 300000, 400000)
    assert (person["voluntary"], person["debit"], person["paid"], person["due"]) == (4000, 70000, 60000, 266000)
    assert service.sheet(*period)["snapshot"] == month["snapshot"]
    assert not service.sheet(*period)["settlements"]


@pytest.mark.parametrize("channel", ["cash", "card"])
def test_payment_once_in_month_archive_and_cancellation(payroll, channel):
    _, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    service.set_pay_method(*period, "driver", "hour", 250)
    _shift(payroll, CUTOFF)
    _shift(payroll, "2024-10-15", hours=2)
    initial = service.sheet(*period)
    service.prepare_statement(*period, -1, expected=initial["snapshot"], previous=None)
    preview = service.settlement_preview(*args)
    assert preview["people"]["driver"]["due"] == 200000
    with pytest.raises(ValueError):
        _pay(service, args, preview, "2000.01", channel=channel)
    key = uuid4().hex
    receipt = _pay(service, args, preview, 2000, channel=channel, key=key)
    assert _pay(service, args, preview, 2000, channel=channel, key=key) == receipt
    with pytest.raises(ValueError):
        _pay(service, args, preview, 1999, channel=channel, key=key)
    after = service.sheet(*period)
    person = after["people"]["driver"]
    assert statement_changes(after, -1) == [(person["name"], "Изменён")]
    assert (person["gross"], person["early_paid"], person["due"], person["early_cutoff"]) == (
        250000, 200000, 50000, CUTOFF)
    assert (person["paid"], person["card_salary"]) == ((200000, 0) if channel == "cash" else (0, 200000))
    row, = after["settlements"]
    assert (row["id"], row["channel"], row["before_cents"], row["cents"]) == (receipt, channel, 200000, 200000)
    assert not row["voided"] and row["actor"] == "cloud" and row["paid_on"] == PAID_ON
    assert not after["advances"] and not service.sheet(*period[:2], "2024-11")["settlements"]
    assert service.settlement_preview(*args)["people"]["driver"]["due"] == 0
    with pytest.raises(ValueError):
        _pay(service, args, service.settlement_preview(*args), 1, channel=channel)
    service.add_item(*period, "driver", "extra", 100, "Уточнение")
    assert service.sheet(*period)["people"]["driver"]["due"] == 60000
    stored = service.saved_settlement(*period, receipt)
    assert stored["cutoff"] == CUTOFF and stored["people"]["driver"]["due"] == 200000
    assert stored["payment"]["id"] == receipt and not stored["payment"]["voided"]
    if channel == "cash":
        service.void_cash(*period, row["cash_id"], "Исправление")
    else:
        service.stop_item(*period, row["item_id"])
    restored = service.sheet(*period)
    assert restored["people"]["driver"]["due"] == 260000
    assert restored["people"]["driver"]["early_paid"] == 0
    assert restored["settlements"][0]["voided"] and service.saved_settlement(*period, receipt)["payment"]["voided"]


def test_partial_payment_regular_balance_then_recalculation(payroll):
    _, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    item = service.add_item(*period, "driver", "termination", "1500.25", "Компенсация")
    _pay(service, args, service.settlement_preview(*args), "1000.20", channel="card")
    current = service.sheet(*period)
    assert current["people"]["driver"]["due"] == 50005
    service.record_cash(*period, "driver", "2024-11-25", "500.05", receipt_key="regular",
                        expected=current["snapshot"]["driver"])
    assert service.sheet(*period)["people"]["driver"]["balance"] == 0
    assert service.sheet(*period)["cash"][0]["kind"] == "supplement"
    service.stop_item(*period, item)
    changed = service.sheet(*period)["people"]["driver"]
    assert (changed["debt"], changed["due"]) == (150025, 0)


def test_stale_preview_and_simultaneous_confirmations(payroll):
    _, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    service.add_item(*period, "driver", "bonus", 100, "Приказ")
    before = service.settlement_preview(*args)
    service.add_item(*period, "driver", "extra", 10, "Исправление")
    with pytest.raises(ValueError):
        _pay(service, args, before, 40)
    preview = service.settlement_preview(*args)

    def try_record(channel):
        try:
            return _pay(service, args, preview, 40, channel=channel)
        except ValueError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        ids = list(pool.map(try_record, ("cash", "card")))
    assert ids.count(None) == 1
    actual = service.sheet(*period)
    assert len(actual["settlements"]) == 1 and actual["people"]["driver"]["due"] == 7000


@pytest.mark.parametrize("channel", ["cash", "card"])
def test_fresh_preview_also_rejects_repeated_partial_payment_and_allows_correction(payroll, channel):
    _, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    service.add_item(*period, "driver", "extra", 5000, "Приказ")
    receipt = _pay(service, args, service.settlement_preview(*args), 1000, channel=channel)
    with pytest.raises(ValueError, match="уже записана"):
        _pay(service, args, service.settlement_preview(*args), 1000, channel=channel)
    if channel == "card":
        with pytest.raises(ValueError, match="досрочном"):
            service.add_item(*period, "driver", "card_salary", 1000, "Повтор")
    _pay(service, args, service.settlement_preview(*args), 1000, channel=channel, paid_on="2024-10-14")
    assert service.sheet(*period)["people"]["driver"]["due"] == 300000
    assert service.saved_settlement(*period, receipt)["payment"]["before_cents"] == 500000


def test_late_unpriced_work_does_not_prevent_shift_payment_at_dismissal(payroll):
    journal, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    _shift(payroll, CUTOFF, hours=2)
    service.save_time_rate(*period[:2], code="work", unit="shift", target="pay",
                           equipment="Truck", since=MONTH + "-01", price=2500)
    dispatch = tokens["dispatch"]
    row = journal.save(dispatch, dict(data(), employee="driver", work_date="2024-10-14", equipment="Other"))
    journal.transition(dispatch, row["id"], row["revision"], "approved")
    assert service.sheet(*period)["people"]["driver"]["due"] is None
    preview = service.settlement_preview(*args)
    assert preview["people"]["driver"]["due"] == 250000 and preview["later_count"] == 1
    _pay(service, args, preview, 2500)
    assert service.sheet(*period)["people"]["driver"]["due"] is None
    service.save_time_rate(*period[:2], code="work", unit="hour", target="pay",
                           equipment="Other", since=MONTH + "-01", price=300)
    assert service.sheet(*period)["people"]["driver"]["due"] == 240000


def test_scope_and_request_validation(payroll):
    _, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    service.add_item(*period, "driver", "bonus", 200, "Приказ")
    preview = service.settlement_preview(*args)
    for bad_date in ("2024-09-30", "2024-11-01", "2024-10-32", ""):
        with pytest.raises(ValueError):
            service.settlement_preview(*args[:-1], bad_date)
    for params in ({"paid_on": "2024-10-11"}, {"paid_on": "9999-12-31"}, {"channel": "transfer"}):
        with pytest.raises(ValueError):
            _pay(service, args, preview, 1, **params)
    for amount in (0, -1, "0.001", "200.01"):
        with pytest.raises(ValueError):
            _pay(service, args, preview, amount)
    receipt = _pay(service, args, preview, 200)
    for who in ("driver", "dispatch"):
        other = tokens[who], *args[1:]
        with pytest.raises(PermissionError):
            service.settlement_preview(*other)
        with pytest.raises(PermissionError):
            _pay(service, other, preview, 200)
        with pytest.raises(PermissionError):
            service.saved_settlement(*other[:3], receipt)
    with pytest.raises(ValueError):
        service.saved_settlement(*period[:2], "2024-11", receipt)
    assert len(service.sheet(*period)["settlements"]) == 1


def test_incomplete_salary_waits_for_confirmed_norm(payroll):
    _, service, tokens = payroll
    period = tokens["cloud"], "default", MONTH
    args = *period, "driver", CUTOFF
    service.set_salary(*period, "driver", 40000)
    _shift(payroll, CUTOFF)
    preview = service.settlement_preview(*args)
    assert preview["people"]["driver"]["due"] is None
    with pytest.raises(ValueError):
        _pay(service, args, preview, 1)
    assert not service.sheet(*period)["cash"] and not service.sheet(*period)["settlements"]


def test_early_card_salary_is_not_reimported_from_1c(team):
    _, service, tokens, employee = team
    period = tokens["cloud"], "default", MONTH
    args = *period, employee, CUTOFF
    service.add_item(*period, employee, "termination", 1000, "Расчёт")
    _pay(service, args, service.settlement_preview(*args), 1000, channel="card")
    preview = service.import_payments(*period, export())
    assert next(row for row in preview["rows"] if row["kind"] == "card_salary")["reason"]
    with pytest.raises(ValueError):
        service.import_payments(*period, export(), expected=preview, selected=[(6, "card_salary")])
    assert service.sheet(*period)["people"][employee]["due"] == 0


def test_imported_salary_already_on_card_requires_reconciliation_before_card_payment(team):
    _, service, tokens, employee = team
    period = tokens["cloud"], "default", MONTH
    args = *period, employee, CUTOFF
    service.add_item(*period, employee, "termination", 3000, "Расчёт")
    content = export()
    check = service.import_payments(*period, content)
    service.import_payments(*period, content, expected=check, selected=[(6, "card_salary")])
    preview = service.settlement_preview(*args)
    assert preview["people"][employee]["due"] == 200000
    with pytest.raises(ValueError, match="1С"):
        _pay(service, args, preview, 2000, channel="card")
    assert not service.sheet(*period)["settlements"]
