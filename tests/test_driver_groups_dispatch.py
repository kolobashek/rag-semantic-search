"""Driver-group filters, totals and drill-down in the dispatch journal."""

from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_column_filters import active_filters, clear_column, journal_choices, restored_filters
from rag_catalog.ui.work_shifts_view import _summary_rows


def test_driver_group_choices_and_summary_use_group_ids_and_respect_access():
    result = dict(driver_group_options={"north": "Погрузчики · Север", "south": "Погрузчики · Юг"},
                  workplaces=[], organizations=[], equipment_options={}, partners=[])
    saved = {"driver_group": "south"}
    values = restored_filters(saved, {}, True)
    choices = journal_choices(result, values, {}, True)
    assert active_filters(values, choices, {}) == {"driver_group": "Погрузчики · Юг"}
    assert clear_column("driver_group", values) == {"driver_group": ""}
    assert restored_filters(saved, {}, False)["driver_group"] == ""
    assert "driver_group" not in journal_choices(result, values, {}, False)
    minutes = dict(count=2, work_minutes=480, repair_minutes=30, break_minutes=60)
    rows = _summary_rows([dict(minutes, driver_group="north", driver_group_name="Погрузчики"),
                          dict(minutes, driver_group="", driver_group_name="")], choices["driver_group"])
    assert [(r["key"], r["driver_group_name"]) for r in rows] == [
        ("north", "Погрузчики · Север"), ("__none__", "Без группы")]
    assert rows[0]["hours"] == 8 and rows[0]["repair"] == .5 and rows[0]["breaks"] == 1


def test_filter_from_group_summary_spans_journal_pages(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    group = journal.save_driver_group(token, "north", "Водители автобусов")
    today = date.today().isoformat()
    for i in range(12):
        employee = journal.save_employee(token, organization_id="north", create=True, offline=True,
                                         display_name=f"Водитель {i}")
        if i:
            journal.set_driver_group(token, "north", employee, group, today)
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=today,
                                 shift_number=1, employee=employee, equipment=f"Автобус {i}",
                                 workplace="База", hours=2, repair_hours=1, waybill_number=f"GRP-{i}"))
    auth.save_settings_section(username=ADMIN, section="shifts", settings={"page_size": 10})
    sign_in(page, url, ADMIN, password)
    summary = page.get_by_role("button", name="Сводка", exact=True)
    paginator = page.locator(".rag-shift-view .rag-journal-pages")
    expect(paginator).to_contain_text("1–10 из 12")
    summary.click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_text("Группы водителей", exact=True).click()
    buses = dialog.get_by_role("row").filter(has_text="Водители автобусов")
    expect(buses.get_by_role("cell", name="22", exact=True)).to_be_visible()
    buses.get_by_role("button", name="Показать смены группы Водители автобусов").click()
    expect(dialog).to_be_hidden()
    expect(paginator).to_contain_text("1–10 из 11")
    page.get_by_role("button", name="Фильтр: Группа водителей", exact=True).click()
    popup = page.locator(".rag-column-filter:visible")
    unassigned = popup.get_by_role("option", name="Без группы", exact=True)
    expect(unassigned.locator(".rag-filter-count")).to_have_text("1", timeout=10000)
    unassigned.click()
    expect(paginator).to_contain_text("1–1 из 1")
    page.reload()
    expect(page.locator(".rag-shift-journal tbody tr")).to_contain_text("GRP-0")
    page.get_by_role("button", name="Снять фильтр: Группа водителей").click()
    expect(paginator).to_contain_text("1–10 из 12")
    page.get_by_role("button", name="Сортировать: Группа водителей", exact=True).click()
    expect(page.get_by_role("button", name="Убрать сортировку: Группа водителей")).to_be_visible()
    heading = page.locator(".rag-shift-journal .rag-driver-head").filter(has_text="Водители автобусов")
    expect(heading).to_contain_text("11")
    page.set_viewport_size({"width": 360, "height": 780})
    expect(page.locator(".rag-shift-card .rag-driver-head").filter(has_text="Водители автобусов")).to_be_visible()
    page.locator(".rag-journal-tools").get_by_text("По группам", exact=True).click()
    expect(heading).to_have_count(0)
