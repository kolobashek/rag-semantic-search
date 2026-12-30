"""A payroll owner without dispatch access records numbered exits from the payroll page."""

from test_employee_access_browser import ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_salary_timesheet_browser import OWNER
from test_salary_timesheet_browser import salary_office as salary_office


def test_monthly_exits_from_payroll(office, pages, salary_office):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    journal, payroll, admin, owner = salary_office
    name = "Васильев Пётр Тестович"
    month = "2026-04"
    employer = payroll.create_employer(owner, "north", "Гараж")["id"]
    employee = journal.save_employee(admin, organization_id="north", offline=True, create=True, display_name=name,
                                     employer_id=employer, hire_date="2026-04-02")
    journal.set_driver_group(owner, "north", employee, "north:driver_mechanic", "2026-04-01")
    payroll.set_pay_method(owner, "north", month, employee, "shift", 2450)
    sign_in(page, url, OWNER, password)
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    view.get_by_label("Расчётный месяц", exact=True).fill(month)
    view.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    expect(view.get_by_role("row").filter(has_text=name)).to_have_count(1)
    launch = view.get_by_role("button", name="Отметить выходы", exact=True)
    launch.click()
    dialog = page.get_by_role("dialog").first
    grid = dialog.locator(".rag-exit-sheet")
    person = grid.locator(f"tr[data-employee='{employee}']")
    expect(person).to_contain_text(name)
    expect(person).to_contain_text("Водитель-слесарь")
    expect(person.locator("td[data-day]")).to_have_count(30)

    def day(number):
        return person.locator(f"td[data-day='2026-04-{number:02d}'] [role=checkbox]")

    def confirm():
        grid.get_by_role("button", name="Сохранить и подтвердить", exact=True).click()
        page.get_by_role("button", name="Подтвердить", exact=True).click()

    expect(day(1)).to_be_disabled()
    day(2).click()
    day(3).press("Space")
    expect(person.locator(".st-total")).to_have_text("2")
    dialog.get_by_role("button", name="Смена 2", exact=True).click()
    page.get_by_role("button", name="Вернуться к табелю", exact=True).click()
    expect(day(2)).to_be_checked()
    expect(day(3)).to_be_checked()
    search = grid.get_by_label("Поиск по ФИО", exact=True)
    search.fill("Иванов")
    expect(person).to_be_hidden()
    save = grid.get_by_role("button", name="Сохранить черновик", exact=True)
    expect(save).to_be_disabled()
    grid.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    save.click()
    expect(person.locator("td.st-draft")).to_have_count(2)
    draft = payroll.sheet(owner, "north", month)["people"][employee]
    assert (draft["pending_exits"], draft["exits"], draft["estimate"]) == (2, 0, 0)
    confirm()
    expect(person.locator("td.st-approved")).to_have_count(2)
    expect(day(2)).to_be_disabled()
    dialog.get_by_role("button", name="Смена 2", exact=True).click()
    expect(day(2)).not_to_be_checked()
    day(2).click()
    confirm()
    expect(person.locator("td.st-approved")).to_have_count(1)
    page.set_viewport_size({"width": 390, "height": 844})
    expect(grid).to_be_visible()
    assert grid.evaluate("e => e.getBoundingClientRect().left >= 0 && e.getBoundingClientRect().right <= innerWidth")
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    expect(dialog).to_be_hidden()
    page.set_viewport_size({"width": 1280, "height": 800})
    expect(view.get_by_role("row").filter(has_text=name)).to_contain_text("7350.00")
    result = payroll.sheet(owner, "north", month)["people"][employee]
    assert (result["pending_exits"], result["exits"], result["minutes"], result["estimate"]) == (0, 3, 0, 735000)
    actual = journal.month_sheet(admin, month, attendance_only=True)[employee]
    assert actual["exits"] == [(2, 1, True), (2, 2, True), (3, 1, True)]
    launch.click()
    expect(person.locator("td.st-approved")).to_have_count(2)
