"""Attendance-based pay in estimates, payslips and the advance calendar."""

from pathlib import Path

from test_employee_access_browser import ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts

from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_pay_reports import render
from rag_catalog.ui.shift_payroll_view import exit_detail, rate_label


def test_exit_rate_and_unpriced_payslip(payroll):
    _, service, tokens = payroll
    scope = tokens["cloud"], "default", "2026-10"
    service.add_item(*scope, "driver", "bonus", 500, "Премия")
    sheet = service.sheet(*scope)
    person = sheet["people"]["driver"]
    person.update(per_shift=True, exits=2, pending_exits=1, unpriced_exits=1, base=None, due=None, minutes=300, trips=7)
    first = dict(shift_id=1, employee="driver", name="Тест", day="2026-10-04", shift_number=1,
                 status="approved", price=None, amount=None, since="", driver_group_name="Водители <1>")
    second = dict(first, shift_id=2, day="2026-10-05", price=150000, amount=150000, since="2026-10-05")
    pending = dict(second, shift_id=3, day="2026-10-06", status="draft")
    sheet["exits"] = [second, first, pending]
    assert rate_label(person, {150000}) == "1500.00"
    assert rate_label(person, {None}) == "Не задана"
    assert rate_label(person, {None, 150000}) == "Разные ставки"
    assert exit_detail(first)["source"] == "Нет ставки за выход"
    assert exit_detail(second)["source"] == "По должности с 05.10.2026"
    statement = render(sheet, "Тест", scope[2])
    slip = render(sheet, "Тест", scope[2], employee="driver")
    for html in (statement, slip):
        assert "Выходов подтверждено 2" in html
        assert "Без подтверждения 1" in html
        assert "Без ставки за выход 1" in html
    assert "За выход" in slip and "Нет ставки" in slip and "1500.00" in slip
    assert "Работа: 5 ч" in slip and "Рейсы: 7" in slip
    assert "Водители &lt;1&gt;" in slip
    assert slip.index("04.10.2026") < slip.index("05.10.2026")
    assert "06.10.2026" not in slip


def test_group_shift_pay_and_advance_date(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    username = "exit-manager"
    assert auth.admin_create_user(username=username, password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_delegate(username, organization_id="north", enabled=True)
    token = auth.create_session(username=username)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    args = token, "north"
    terms = dict(since="2025-03-01", pay_day=25, per_shift=True, shift_cents=150000)
    group = journal.save_driver_group(*args, "Легковые тест", title="Водитель тестовый", terms=terms)
    journal.save_driver_group(*args, "Легковые тест", group_id=group, revision=1,
                              terms=dict(terms, since="2025-06-01", pay_day=15))
    name = "Тестовый Водитель"
    employee = journal.save_employee(token, organization_id="north", offline=True, create=True, display_name=name)
    journal.set_driver_group(*args, employee, group, "2025-03-01")
    for d, hours in ((3, 5), (4, 0), (5, 0)):
        row = journal.save(token, dict(organization_id="north", organization=ORG, work_date=f"2025-03-0{d}",
                                       entry_type="attendance", shift_number=1, employee=employee,
                                       hours=hours, exit_only=not hours))
        if d < 5:
            journal.transition(token, row["id"], row["revision"], "approved")

    sign_in(page, url, username, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Расчётный месяц", exact=True).fill("2025-03")
    view.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    person = view.get_by_role("row").filter(has_text=name)
    expect(person).to_contain_text("За выход")
    expect(person).to_contain_text("1500.00")
    expect(person).to_contain_text("3000.00")
    expect(person).to_contain_text("25.04.2025")
    expect(view.get_by_text("Выходов подтверждено 2 · Без подтверждения 1", exact=False)).to_be_visible()
    view.get_by_role("tab", name="Часы и рейсы", exact=True).click()
    entries = view.get_by_role("row").filter(has_text="Выход · 1-я смена")
    expect(entries).to_have_count(3)
    expect(entries.first).to_contain_text("1 выход")
    entries.first.get_by_role("checkbox").click()
    expect(view.get_by_role("button", name="Ставка смены", exact=True)).to_be_disabled()
    view.get_by_role("tab", name="Авансы", exact=True).click()
    view.get_by_role("button", name="Добавить аванс", exact=True).click()
    dialog = page.get_by_role("dialog").last
    dialog.get_by_label("Сотрудник", exact=True).click()
    page.get_by_role("option", name=name, exact=True).click()
    issued = dialog.get_by_label("Дата выдачи", exact=True)
    issued.fill("2025-04-20")
    expect(dialog).to_contain_text("выплата 25.04.2025")
    issued.fill("2025-07-20")
    expect(dialog).to_contain_text("выплата 15.08.2025")
