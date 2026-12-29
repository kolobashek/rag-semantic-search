"""A payroll owner without dispatch access records actual hours in the salary timesheet."""

from datetime import date
from pathlib import Path

import pytest
from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal

OWNER = "timesheet-owner"


@pytest.fixture(scope="module")
def salary_office(office):
    _, _, auth, password = office
    assert auth.admin_create_user(username=OWNER, password=password, roles=["user"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_owner(OWNER)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    return journal, MonthlyPayroll(journal), auth.create_session(username=ADMIN), auth.create_session(username=OWNER)


def _open_timesheet(page, office, month, name):
    from playwright.sync_api import expect

    _, url, _, password = office
    sign_in(page, url, OWNER, password)
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    view.get_by_label("Расчётный месяц", exact=True).fill(month)
    view.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    expect(view.get_by_role("row").filter(has_text=name)).to_have_count(1)
    view.get_by_role("button", name="Табель", exact=True).click()
    dialog = page.get_by_role("dialog").first
    expect(dialog).to_contain_text("Табель окладников")
    return dialog


def test_payroll_owner_drafts_month_and_confirms_week(office, pages, salary_office):
    from playwright.sync_api import expect

    page, _ = pages
    journal, payroll, admin, owner = salary_office
    name = "Иванова Анна Тестовна"
    employer = "Фабрика"
    journal.save_reference(admin, "organization", employer, organization_id="north")
    employer_id = next(r["id"] for r in journal.references(admin) if r["name"] == employer)
    employee = journal.save_employee(admin, organization_id="north", offline=True, create=True,
                                     display_name=name, employer_id=employer_id, hire_date="2025-03-03")
    month = "2025-03"
    payroll.set_salary(owner, "north", month, employee, 84_000)
    norm = [480 if date(2025, 3, day).weekday() < 5 else 0 for day in range(1, 32)]
    payroll.set_norm(owner, "north", month, norm, revision=None)

    def recorded_hours(status):
        rows = journal.list(admin, employee=employee, date_from="2025-03-01", date_to="2025-03-31")["rows"]
        rows.sort(key=lambda r: r["work_date"])
        assert [(r["work_date"], r["work_minutes"]) for r in rows] == [("2025-03-03", 450), ("2025-03-04", 480)]
        assert all(r["entry_type"] == "attendance" and r["organization"] == employer and r["status"] == status
                   for r in rows)
        return [r["id"] for r in rows]

    dialog = _open_timesheet(page, office, month, name)
    grid = dialog.locator(".rag-salary-sheet")
    person = grid.locator(f"tr[data-employee='{employee}']")
    expect(person).to_contain_text(name)
    expect(person).to_contain_text(f"{employer} · 03.03.2025")
    expect(person.locator("td[data-day]")).to_have_count(31)

    def hours(day):
        return person.locator(f"td[data-day='2025-03-{day:02d}'] input")

    expect(hours(2)).not_to_be_editable()
    hours(3).fill("7,5")
    hours(3).press("Tab")
    expect(hours(4)).to_be_focused()
    dialog.get_by_role("button", name="Неделя", exact=True).click()
    warning = page.get_by_role("dialog").last
    expect(warning).to_contain_text("Несохранённые изменения")
    warning.get_by_role("button", name="Вернуться к табелю", exact=True).click()
    expect(hours(4)).to_be_editable()
    expect(person.locator("td[data-day]")).to_have_count(31)
    expect(hours(3)).to_have_value("7:30")
    hours(4).fill("8")
    hours(4).press("Tab")
    expect(hours(3)).to_have_value("7:30")
    expect(hours(4)).to_have_value("8")
    expect(person.locator(".st-total")).to_have_text("15:30")
    grid.get_by_role("button", name="Сохранить черновик", exact=True).click()
    expect(person.locator("td.st-draft")).to_have_count(2)
    dialog.get_by_role("button", name="Неделя", exact=True).click()
    dialog.get_by_label("День недели", exact=True).fill("2025-03-05")
    expect(person.locator("td[data-day]")).to_have_count(7)
    expect(hours(3)).to_have_value("7:30")
    expect(hours(4)).to_have_value("8")
    draft_ids = recorded_hours("draft")
    pay = payroll.sheet(owner, "north", month)["people"][employee]
    assert (pay["minutes"], pay["pending"], pay["estimate"]) == (0, 930, 0)

    page.set_viewport_size({"width": 390, "height": 844})
    expect(grid).to_be_visible()
    assert grid.evaluate("e => e.getBoundingClientRect().left >= 0 && e.getBoundingClientRect().right <= innerWidth")
    scroller = grid.locator(".st-scroll")
    assert scroller.evaluate("e => e.scrollWidth > e.clientWidth")
    scroller.evaluate("e => e.scrollLeft = e.scrollWidth")
    expect(person.locator(".st-person")).to_be_in_viewport()
    expect(hours(9)).to_be_in_viewport()
    expect(person.locator(".st-total")).to_be_in_viewport()
    grid.get_by_role("button", name="Сохранить и подтвердить", exact=True).click()
    confirmation = page.get_by_role("dialog").last
    expect(confirmation).to_contain_text("Количество — 2, часов — 15:30")
    confirmation.locator("summary").filter(has_text=employer).click()
    expect(confirmation.get_by_role("listitem")).to_contain_text(f"{name} · 15:30 ч")
    confirmation.get_by_role("button", name="Подтвердить", exact=True).click()
    expect(person.locator("td.st-approved")).to_have_count(2)
    expect(hours(3)).not_to_be_editable()
    expect(hours(4)).not_to_be_editable()
    assert recorded_hours("approved") == draft_ids
    pay = payroll.sheet(owner, "north", month)["people"][employee]
    # 84 000 ₽ / 168 h * 15.5 h, in kopecks.
    assert (pay["minutes"], pay["pending"], pay["estimate"]) == (930, 0, 775_000)

    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    expect(dialog).to_be_hidden()
    page.set_viewport_size({"width": 1280, "height": 800})
    view = page.locator(".rag-payroll-view")
    expect(view.get_by_role("row").filter(has_text=name)).to_contain_text("7750.00")
    view.get_by_role("button", name="Табель", exact=True).click()
    expect(hours(3)).to_have_value("7:30")
    expect(hours(4)).to_have_value("8")
    expect(person.locator("td.st-approved")).to_have_count(2)
    assert recorded_hours("approved") == draft_ids


def test_payroll_owner_adds_employment_from_timesheet(office, pages, salary_office):
    from playwright.sync_api import expect

    page, _ = pages
    journal, payroll, admin, owner = salary_office
    employer = "Мастерская"
    journal.save_reference(admin, "organization", employer, organization_id="north")
    name = "Петров Пётр Тестович"
    employee = journal.save_employee(admin, organization_id="north", offline=True, create=True, display_name=name)
    payroll.set_salary(owner, "north", "2025-04", employee, 60_000)

    sheet = _open_timesheet(page, office, "2025-04", name)
    person = sheet.locator(f"tr[data-employee='{employee}']")
    expect(person).to_contain_text("Нет работодателя")
    workday = person.locator("td[data-day='2025-04-08'] input")
    expect(workday).not_to_be_editable()
    sheet.get_by_label("Организация явки", exact=True).click()
    page.get_by_role("option", name=employer, exact=True).click()
    expect(workday).to_be_editable()
    workday.fill("6")
    sheet.get_by_role("button", name="Сохранить черновик", exact=True).click()
    expect(person.locator("td.st-draft")).to_have_count(1)
    row, = journal.list(admin, employee=employee, date_from="2025-04-01", date_to="2025-04-30")["rows"]
    assert (row["organization"], row["status"], row["work_minutes"]) == (employer, "draft", 360)
    assert employee not in payroll.employment_options(owner, "north")["periods"]

    person.get_by_role("button", name=f"Трудоустройство · {name}", exact=True).click()
    edit = page.get_by_role("dialog").last
    expect(edit.get_by_label("Дата приёма", exact=True)).to_be_visible()
    edit.get_by_label("Работодатель", exact=True).click()
    page.get_by_role("option", name=employer, exact=True).click()
    edit.get_by_label("Дата приёма", exact=True).fill("2025-04-07")
    edit.get_by_role("button", name="Сохранить", exact=True).click()
    expect(person).to_contain_text(f"{employer} · 07.04.2025")
    expect(person.locator("td[data-day='2025-04-06'] input")).not_to_be_editable()
    expect(person.locator("td[data-day='2025-04-07'] input")).to_be_editable()
    expect(workday).to_have_value("6")
    period, = payroll.employment_options(owner, "north")["periods"][employee]
    assert (period["employer"], period["hired_on"]) == (employer, "2025-04-07")
