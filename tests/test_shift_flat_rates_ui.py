"""A single paid shift may use a personal rate, a job rate or a tariff."""

from pathlib import Path

from test_employee_access_browser import ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_pay_reports import method_label, render
from rag_catalog.ui.shift_payroll_view import exit_detail, rate_label


def test_shift_sources_and_conflict_in_slip(payroll):
    _, service, tokens = payroll
    scope = tokens["cloud"], "default", "2026-10"
    service.add_item(*scope, "driver", "bonus", 500, "Премия")
    sheet = service.sheet(*scope)
    person = sheet["people"]["driver"]
    person.update(per_shift=True, exits=3, unpriced_exits=1, base=None, due=None, flat_shift_rate=True,
                  shift_rate_conflict=True)
    first = dict(shift_id=1, employee="driver", name="Тест", day="2026-10-04", shift_number=1, source="rate",
                 status="approved", price=150000, amount=150000, since="2026-10-01", driver_group_name="",
                 conflict=False)
    by_job = dict(first, shift_id=2, day="2026-10-05", source="group", driver_group_name="Группа <1>")
    conflict = dict(first, shift_id=3, day="2026-10-06", source="conflict", price=None, amount=None, conflict=True)
    sheet["exits"] = [first, by_job, conflict]
    assert method_label(person) == "За смену"
    assert rate_label(person, {None}) == "Разные ставки"
    assert exit_detail(first)["source"] == "Тариф с 01.10.2026"
    assert exit_detail(by_job)["source"] == "По должности с 01.10.2026"
    assert exit_detail(conflict)["shift_rate_conflict"] and not exit_detail(conflict)["unpaid_exit"]
    slip = render(sheet, "Тест", scope[2], employee="driver")
    assert "За смену" in slip and "Тариф с 01.10.2026" in slip and "Группа &lt;1&gt;" in slip
    assert "Разные ставки за одну смену" in slip
    assert "Нет ставки за выход" not in slip


def test_shift_tariff_and_personal_rate_in_payroll(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    username = "shift-rate-manager"
    assert auth.admin_create_user(username=username, password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_delegate(username, organization_id="north", enabled=True)
    token = auth.create_session(username=username)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    service = MonthlyPayroll(journal)
    scope = token, "north", "2025-03"
    name = "Водитель Сменный"
    employee = journal.save_employee(token, organization_id="north", offline=True, create=True, display_name=name)
    shift = journal.save(token, dict(organization_id="north", organization=ORG, work_date="2025-03-03",
                                     entry_type="attendance", shift_number=1, employee=employee, hours=3))
    journal.transition(token, shift["id"], shift["revision"], "approved")

    sign_in(page, url, username, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Расчётный месяц", exact=True).fill(scope[2])
    view.get_by_role("tab", name="Тарифы", exact=True).click()
    view.get_by_role("button", name="Новый тариф", exact=True).click()
    form = page.get_by_role("dialog").last
    per_shift = form.get_by_role("button", name="За смену", exact=True)
    price = form.get_by_label("Ставка за смену, ₽", exact=True)
    form.get_by_role("button", name="Работа", exact=True).click()
    per_shift.click()
    expect(price).to_be_visible()
    form.get_by_role("button", name="Ремонт", exact=True).click()
    expect(per_shift).to_have_count(0)
    expect(form.get_by_label("Ставка, ₽ за единицу", exact=True)).to_be_visible()
    form.get_by_role("button", name="Работа", exact=True).click()
    form.get_by_label("Для кого", exact=True).click()
    page.get_by_role("option", name="Заказчик, с НДС", exact=True).click()
    expect(per_shift).to_have_count(0)
    form.get_by_label("Для кого", exact=True).click()
    page.get_by_role("option", name="Сотрудник", exact=True).click()
    per_shift.click()
    price.fill("2300")
    form.get_by_role("button", name="Сохранить тариф", exact=True).click()
    rate = view.get_by_role("row").filter(has_text="За смену")
    expect(rate).to_contain_text("2300.00")
    rate.dblclick()
    expect(price).to_have_value("2300")
    price.fill("2350")
    form.get_by_role("button", name="Сохранить тариф", exact=True).click()
    expect(rate).to_contain_text("2350.00")
    view.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    row = view.get_by_role("row").filter(has_text=name)
    expect(row).to_contain_text("За смену")
    expect(row).to_contain_text("2350.00")
    general = service.sheet(*scope)
    assert general["people"][employee]["base"] == 235000
    assert "Тариф с 01.03.2025" in render(general, ORG, scope[2], employee=employee)

    view.get_by_role("button", name="Настройки зарплаты", exact=True).click()
    page.get_by_role("button", name="Оклад и тарифы", exact=True).click()
    form.get_by_label("Сотрудник", exact=True).click()
    page.get_by_role("option", name=name, exact=True).click()
    form.get_by_role("radio", name="За смену", exact=True).click()
    expect(form).to_contain_text("Одна смена оплачивается один раз")
    price.fill("2600")
    form.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("За смену")
    expect(row).to_contain_text("2600.00")
    personal = service.sheet(*scope)
    assert personal["people"][employee]["base"] == 260000
    assert "Личная ставка с 03.2025" in render(personal, ORG, scope[2], employee=employee)
    view.get_by_role("tab", name="Часы и рейсы", exact=True).click()
    entry = view.get_by_role("row").filter(has_text=name).filter(has_text="03.03.2025")
    expect(entry).to_have_count(1)
    expect(entry).to_contain_text("Личная ставка с 03.2025")
    expect(entry).to_contain_text("1 смена")
