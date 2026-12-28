"""Counts describe the result of picking a filter, including rows on other pages."""

from datetime import date
from pathlib import Path

import pytest
from test_employee_access_browser import ADMIN, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture(scope="module")
def driver(office):
    _, _, auth, _ = office
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for name in ("Север", "Юг"):
        journal.save_reference(token, "organization", name, organization_id="north")
    refs = {r["name"]: r["id"] for r in journal.references(token) if r["kind"] == "organization"}
    employees = []
    for i in range(12):
        issuer = "Юг" if i == 1 else "Север"
        employee = journal.save_employee(token, organization_id="north", create=True, offline=True,
                                         employer_id=refs[issuer], hire_date=date.today().isoformat(),
                                         display_name="Лапин Иван" if i == 0 else f"Водитель {i}")
        employees.append(employee)
        # Two submitted shifts on the same machine, one at each site. The rest are drafts.
        south = i == 1
        row = journal.save(token, dict(organization_id="north", organization=issuer,
                                       employee=employee, work_date=date.today().isoformat(),
                                       shift_number=2 if south else 1, equipment="Автокран" if i < 2 else "Самосвал",
                                       workplace="Склад" if south else "Карьер", partner="Порт" if south else "Рудник",
                                       hours=8, waybill_number=f"КР-{i}" if i < 2 else ""))
        if i < 2:
            journal.transition(token, row["id"], row["revision"], "submitted")
    return journal.users(token)[employees[0]]


@pytest.fixture
def journal_page(office, pages, driver):
    from playwright.sync_api import expect

    _, url, auth, password = office
    auth.save_settings_section(username=ADMIN, section="shifts", settings={"page_size": 10})
    page, _ = pages
    sign_in(page, url, ADMIN, password)
    expect(page.locator(".rag-journal-pages")).to_contain_text("1–10 из 12")
    return page


def _option(scope, label, count):
    from playwright.sync_api import expect

    option = scope.get_by_role("option", name=label, exact=True)
    expect(option.locator(".rag-filter-count")).to_have_text(str(count), timeout=10000)
    return option


def test_column_counts_span_pages_ignore_own_filter_and_stay_out_of_search(journal_page, driver):
    from playwright.sync_api import expect

    page = journal_page
    popup = page.locator(".rag-column-filter:visible")

    def open_filter(field):
        expect(popup).to_be_hidden()
        page.get_by_role("button", name="Фильтр: " + field, exact=True).click()
        expect(popup).to_be_visible()

    for field, label, count in (
        ("Объект", "Карьер", 11), ("Техника", "Автокран", 2), ("Сотрудник", driver, 1),
        ("Организация", "Север", 11), ("Контрагент", "Рудник", 11), ("Смена", "Смена 1", 11),
    ):
        open_filter(field)
        _option(popup, label, count)
        if field == "Объект":
            popup.get_by_label(field, exact=True).fill("11")
            expect(popup.get_by_text("Нет подходящих значений", exact=True)).to_be_visible()
            expect(popup.get_by_role("option")).to_have_count(0)
        popup.get_by_role("button", name="Закрыть фильтр").click()

    open_filter("Статус")
    _option(popup, "Подтверждено", 0)
    _option(popup, "На проверке", 2).click()
    pager = page.locator(".rag-journal-pages")
    expect(pager).to_contain_text("1–2 из 2")
    open_filter("Объект")
    _option(popup, "Карьер", 1).click()
    expect(pager).to_contain_text("1–1 из 1")
    open_filter("Статус")
    _option(popup, "Все статусы", 11)
    _option(popup, "Черновик", 10).click()
    expect(pager).to_contain_text("1–10 из 10")
    expect(page.locator(".rag-shift-journal tbody").get_by_text("Оформить", exact=True)).to_have_count(10)


def test_dialog_counts_follow_unapplied_choices(journal_page, driver):
    from playwright.sync_api import expect

    page = journal_page
    page.get_by_role("button", name="Фильтры", exact=True).click()
    dialog = page.get_by_role("dialog")
    for field, label, count in (
        ("Объект", "Карьер", 11), ("Организация", "Север", 11), ("Контрагент", "Рудник", 11),
        ("Смена", "Смена 1", 11), ("Статус", "На проверке", 1),
        ("Сотрудник", driver, 1), ("Техника", "Автокран", 1),
    ):
        control = dialog.get_by_label(field, exact=True)
        if field in ("Смена", "Статус"):
            control.click()
        else:
            control.fill(label[:3])
        if field == "Статус":
            _option(page, "Подтверждено", 0)
        _option(page, label, count).click()

    pager = page.locator(".rag-journal-pages")
    expect(pager).to_contain_text("1–10 из 12")
    dialog.get_by_role("button", name="Применить фильтры").click()
    expect(pager).to_contain_text("1–1 из 1")
    expect(page.locator(".rag-shift-journal tbody tr")).to_contain_text("КР-0")
