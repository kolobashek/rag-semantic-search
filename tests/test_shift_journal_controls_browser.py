"""Journal page size, selection identity and the boundary between typed and applied filters."""

from datetime import date, timedelta
from pathlib import Path

import pytest
from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture(scope="module", autouse=True)
def _seed(office):
    _, _, auth, _ = office
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for i in range(201):
        place = ("Склад" if i % 2 else "Карьер") if i < 8 else "База"
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                                 shift_number=1, equipment=f"Самосвал {i}", workplace=place,
                                 hours=1, waybill_number=f"ТР-{i}" if i % 3 else ""))


def test_page_size_range_full_selection_and_persistence(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, other = pages
    office[2].save_settings_section(username=ADMIN, section="shifts", settings={})
    sign_in(page, url, ADMIN, password)
    table = page.locator(".rag-shift-journal")
    pager = page.locator(".rag-journal-pages")
    expect(pager).to_contain_text("1–50 из 201")
    expect(pager).to_contain_text("Максимум 200")
    size = pager.get_by_role("combobox", name="Строк на странице")
    size.click()
    expect(page.get_by_role("option")).to_have_text(["10", "25", "50", "100", "200"])
    page.get_by_role("option", name="200", exact=True).click()
    expect(pager).to_contain_text("1–200 из 201", timeout=15000)
    expect(table.locator("tbody tr")).to_have_count(200)
    table.locator("thead").get_by_role("checkbox").click()
    bar = page.locator(".rag-shift-selection")
    expect(bar).to_contain_text("Выбрано: 200", timeout=10000)
    expect(bar.get_by_role("button", name="Изменить выбранные")).to_be_enabled()
    expect(bar.get_by_role("button", name="Подтвердить")).to_be_enabled()
    bar.get_by_role("button", name="Снять выделение").click()
    expect(bar).to_be_hidden()
    pager.get_by_role("button", name="Следующая страница").click()
    expect(pager).to_contain_text("201–201 из 201")
    sign_in(other, url, ADMIN, password)
    restored = other.locator(".rag-journal-pages")
    expect(restored).to_contain_text("201–201 из 201")
    expect(restored.get_by_role("combobox")).to_have_value("200")
    size.click()
    page.get_by_role("option", name="10", exact=True).click()
    pager.get_by_role("button", name="Предыдущая страница").click()
    expect(pager).to_contain_text("191–200 из 201")
    page.set_viewport_size({"width": 360, "height": 780})
    pager.scroll_into_view_if_needed()
    expect(pager).to_be_in_viewport(ratio=0.99)
    expect(page.locator("#rag-global-busy.show")).to_have_count(0)
    page.screenshot(path=str(tmp_path / "pager.png"), style=".q-notification { visibility: hidden }")


def test_pending_period_quick_filters_and_sort_selection(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    office[2].save_settings_section(username=ADMIN, section="shifts", settings={})
    sign_in(page, url, ADMIN, password)

    def button(name):
        return page.get_by_role("button", name=name, exact=True)

    table = page.locator(".rag-shift-journal")
    rows = table.locator("tbody tr")
    expect(rows).to_have_count(50)
    start = page.get_by_label("С", exact=True)
    start.fill((date.today() + timedelta(days=1)).isoformat())
    expect(button("Показать смены")).to_be_disabled()
    expect(page.locator(".rag-journal-notice")).to_contain_text("Выгрузка приостановлена")
    button("Документы").click()
    expect(button("Выгрузить")).to_be_disabled()
    page.keyboard.press("Escape")
    button("Вернуть даты").click()
    expect(button("Показать смены")).to_be_enabled()
    button("Период").click()
    button("Сегодня").click()
    expect(start).to_have_value(date.today().isoformat())
    button("Фильтры").click()
    popup = page.get_by_role("dialog")
    popup.get_by_label("Объект", exact=True).fill("Карьер")
    page.get_by_role("option", name="Карьер", exact=True).click()
    popup.get_by_label("Путевой лист", exact=True).click()
    page.get_by_role("option", name="Без номера", exact=True).click()
    expect(popup.get_by_label("№ путевого листа", exact=True)).to_be_disabled()
    button("Применить фильтры").click()
    expect(rows).to_have_count(2)
    expect(rows.locator(".rag-shift-link").get_by_text("Оформить")).to_have_count(2)
    page.locator(".rag-conditions").get_by_text("Объект · Карьер", exact=True).click()
    expect(page.locator(".rag-column-filter:visible")).to_be_in_viewport()
    button("Закрыть фильтр").click()
    selected = rows.filter(has_text="Самосвал 6").get_by_role("checkbox")
    selected.click()
    button("Сортировать: Техника").click()
    expect(rows.first).to_contain_text("Самосвал 0")
    expect(selected).to_be_checked()
    chip = page.locator(".rag-sort-chip")
    assert chip.bounding_box()["height"] <= 36
    page.screenshot(path=str(tmp_path / "controls.png"))
    button("Сбросить фильтры").click()
    expect(rows).to_have_count(50)
    expect(table.locator("tbody [aria-checked=true]")).to_have_count(0)
    expect(start).to_have_value(date.today().isoformat())
    expect(button("Убрать сортировку: Техника")).to_be_visible()
    button("Период").click()
    button("Вчера").click()
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    expect(start).to_have_value(yesterday)
    expect(page.locator(".rag-journal-pages")).to_contain_text("0–0 из 0")
    button("Новая смена").click()
    expect(popup.get_by_label("Дата", exact=True)).to_have_value(yesterday)
