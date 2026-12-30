"""A dispatcher explicitly records an attendance-only shift without inventing hours."""

from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_exit_only_preserves_hours_and_reopens_without_waybill(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    name = "Кузнецов Тестовый"
    employee = journal.save_employee(token, organization_id="north", offline=True, create=True, display_name=name)
    today = date.today().isoformat()
    journal.set_driver_group(token, "north", employee, "north:car", today)
    journal.save_reference(token, "organization", ORG, organization_id="north")

    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form = page.get_by_role("dialog").first
    exit_only = form.get_by_role("checkbox", name="Выход без учёта часов", exact=True)
    expect(exit_only).to_be_hidden()
    form.get_by_label("Вид записи", exact=True).click()
    page.get_by_role("option", name="Явка без техники", exact=True).click()
    expect(exit_only).not_to_be_checked()
    expect(form.get_by_label("Номер путевого листа", exact=True)).to_be_hidden()
    form.get_by_label("Фактически отработал", exact=True).click()
    page.get_by_role("option", name=name + " (без входа)", exact=True).click()
    hours = form.get_by_label("Работа без ремонта и дежурства, ч", exact=True)
    hours.fill("6")
    exit_only.click()
    expect(page.get_by_text("Сначала уберите введённое время", exact=False)).to_be_visible()
    expect(exit_only).not_to_be_checked()
    expect(hours).to_have_value("6")
    hours.fill("0")
    exit_only.click()
    expect(hours).to_be_disabled()
    for label in ("Ремонт, ч", "Перерывы, ч", "Перегон, ч", "Начало смены", "Окончание смены"):
        expect(form.get_by_label(label, exact=True)).to_be_disabled()
    form.get_by_role("button", name="Сохранить", exact=True).click()
    row = page.locator(".rag-shift-journal").get_by_role("row").filter(has_text=name)
    expect(row.get_by_role("cell", name="Выход", exact=True)).to_be_visible()
    saved, = journal.list(token, employee=employee, date_from=today, date_to=today)["rows"]
    assert saved["entry_type"] == "attendance" and saved["exit_only"]
    assert not any(saved[key] for key in ("work_minutes", "repair_minutes", "break_minutes", "time_from",
                                          "time_to", "waybill_number", "equipment"))
    row.get_by_role("checkbox").click()
    page.get_by_role("button", name="Изменить смену", exact=True).click()
    expect(exit_only).to_be_checked()
    expect(hours).to_be_disabled()
    exit_only.click()
    expect(hours).to_be_enabled()
    hours.fill("7")
    form.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row.get_by_role("cell", name="7", exact=True)).to_be_visible()
    updated = journal.get(token, saved["id"])
    assert not updated["exit_only"] and updated["work_minutes"] == 420
