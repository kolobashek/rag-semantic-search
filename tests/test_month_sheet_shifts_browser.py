"""Split and combine multiple same-day shifts in the dispatcher's actual work sheet."""

from pathlib import Path

from test_employee_access_browser import ADMIN, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_actual_work_sheet_splits_same_day_shifts_and_restores_monthly_totals(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    name = "Кузнецов Тестовый"
    employee = journal.save_employee(token, organization_id="north", offline=True, create=True, display_name=name)
    journal.save_reference(token, "organization", "Завод", organization_id="north")
    entry = dict(organization_id="north", organization="Завод", employee=employee, entry_type="attendance",
                 work_date="2026-11-14")
    first = journal.save(token, dict(entry, shift_number=1, hours=5))
    journal.transition(token, first["id"], first["revision"], "approved")
    journal.save(token, dict(entry, shift_number=2, hours=6))
    other_name = "Петров Тестовый"
    other = journal.save_employee(token, organization_id="north", offline=True, create=True, display_name=other_name)
    journal.save(token, dict(entry, employee=other, shift_number=3, hours=4))

    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Документы", exact=True).click()
    page.get_by_role("button", name="Табель", exact=True).click()
    dialog = page.get_by_role("dialog").filter(has_text="Табель фактической работы")
    dialog.get_by_label("Месяц", exact=True).fill("2026-11")
    split = dialog.get_by_role("switch", name="По сменам", exact=True)
    expect(split).to_be_checked()
    rows = dialog.get_by_role("row").filter(has_text=name)
    expect(rows).to_have_count(2)
    for label, hours, approved in (("1-я", 5, 5), ("2-я", 6, 0)):
        row = rows.filter(has_text=label)
        expect(row).to_contain_text("Работа")
        expect(row).to_contain_text(f"{hours}:00")
        expect(row.get_by_role("cell").nth(-2)).to_have_text(str(hours))
        expect(row.get_by_role("cell").last).to_have_text(str(approved))

    other_row = dialog.get_by_role("row").filter(has_text=other_name)
    expect(other_row).to_contain_text("3-я")
    summary = dialog.get_by_text("Сотрудников ", exact=False)
    expect(summary).to_have_text("Сотрудников 2 · Всего 15:00 · Подтверждено 5:00")
    dialog.get_by_role("button", name="Фильтр: Сотрудник", exact=True).click()
    page.get_by_role("option", name=name, exact=True).click()
    expect(other_row).to_have_count(0)
    first_employee = "Сотрудников 1 · Всего 11:00 · Подтверждено 5:00"
    expect(summary).to_have_text(first_employee)
    shift_filter = dialog.get_by_role("button", name="Фильтр: Смена", exact=True)
    shift_filter.click()
    second = page.get_by_role("option", name="2-я", exact=True)
    expect(second.locator(".rag-filter-count")).to_have_text("1")
    second.click()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("2-я")
    expect(rows).to_contain_text("6:00")
    expect(summary).to_have_text("Сотрудников 1 · Всего 6:00 · Подтверждено 0:00")

    split.click()
    expect(shift_filter).to_be_hidden()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("11:00")
    expect(rows.get_by_role("cell").nth(-2)).to_have_text("11")
    expect(rows.get_by_role("cell").last).to_have_text("5")
    expect(other_row).to_have_count(0)
    expect(summary).to_have_text(first_employee)
    split.click()
    expect(shift_filter).to_be_visible()
    expect(rows).to_have_count(2)
    expect(other_row).to_have_count(0)
    expect(summary).to_have_text(first_employee)
