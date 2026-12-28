"""Payroll tables use the same controls as the dispatch journal."""

from pathlib import Path

from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_employee_access_browser import sign_in

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal


def test_payroll_tariff_filters_pages_and_edit(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    assert auth.admin_create_user(username="rates-manager", password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_delegate("rates-manager", organization_id="north", enabled=True)
    token = auth.create_session(username="rates-manager")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    service = MonthlyPayroll(journal)
    for site in ("Карьер", "База"):
        journal.save_reference(token, "workplace", site, organization_id="north")
    for number in range(1, 13):
        machine = journal.save_reference(
            token, "equipment", f"Самосвал {number}", organization_id="north",
            registration_number=f"А {number:03d} НУ 42", equipment_category="truck", licence_kind="road", licence_mark="C",
        )
        service.save_time_rate(token, "north", code="work", target="pay", unit="hour", since="2026-11-13",
                               price=number * 100, equipment=machine, workplace="Карьер" if number % 2 else "База")
    sign_in(page, url, "rates-manager", password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    desk.get_by_label("Расчётный месяц", exact=True).fill("2026-11")
    expect(desk.get_by_role("button", name="Новый тариф", exact=True)).to_be_hidden()
    desk.get_by_role("tab", name="Тарифы", exact=True).click()
    expect(desk.get_by_role("button", name="Новый тариф", exact=True)).to_be_enabled()
    for action in ("Добавить аванс", "Добавить операцию", "Выплаты из 1С", "Новый вид"):
        expect(desk.get_by_role("button", name=action, exact=True)).to_be_hidden()
    rows = desk.get_by_role("row").filter(has_text="Самосвал")
    expect(rows.nth(1)).to_contain_text("Самосвал 2 ·")
    expect(rows.first.get_by_role("cell", name="13.11.2026", exact=True)).to_be_visible()
    desk.get_by_label("Строк на странице", exact=True).click()
    page.get_by_role("option", name="10", exact=True).click()
    expect(rows).to_have_count(10)
    edit = desk.get_by_role("button", name="Изменить тариф", exact=True)
    expect(edit).to_be_hidden()
    rows.first.get_by_role("checkbox").click()
    expect(edit).to_be_enabled()
    # Quasar paints this layer over each selected cell. An opaque tint hides the text.
    assert rows.first.locator("td").last.evaluate("""cell => {
        const ctx = document.createElement('canvas').getContext('2d');
        ctx.fillStyle = getComputedStyle(cell, '::after').backgroundColor;
        ctx.fillRect(0, 0, 1, 1);
        return ctx.getImageData(0, 0, 1, 1).data[3] < 100;
    }""")
    desk.get_by_role("button", name="Следующая страница", exact=True).click()
    expect(rows).to_have_count(2)
    expect(edit).to_be_hidden()
    rows.last.get_by_role("cell", name="1200.00", exact=True).dblclick()
    dialog = page.get_by_role("dialog")
    expect(dialog.get_by_label("Действует с", exact=True)).to_have_value("2026-11-13")
    expect(dialog.get_by_label("Ставка, ₽ за единицу", exact=True)).to_have_value("1200")
    dialog.get_by_role("button", name="Отмена", exact=True).click()

    desk.get_by_role("button", name="Фильтр: Объект", exact=True).click()
    site = page.get_by_role("option", name="База", exact=True)
    expect(site.locator(".rag-filter-count")).to_have_text("6")
    site.click()
    expect(rows).to_have_count(6)
    expect(edit).to_be_hidden()
    desk.get_by_role("button", name="Фильтр: Техника", exact=True).click()
    popup = page.locator(".rag-column-filter:visible")
    popup.get_by_label("Техника", exact=True).fill("А012НУ")
    match = page.get_by_role("option", name="Самосвал 12 · гос. А 012 НУ 42", exact=True)
    expect(match.locator(".rag-filter-count")).to_have_text("1")
    match.click()
    expect(rows).to_have_count(1)
    expect(rows.first).to_contain_text("1200.00")
    for width in (1280, 390):
        page.set_viewport_size({"width": width, "height": 900})
        page.screenshot(path=tmp_path / f"rates-{width}.png")
        toolbars = desk.locator(".rag-page-heading:visible, .rag-page-tools:visible")
        expect(toolbars).to_have_count(3)
        assert not toolbars.evaluate_all(
            "nodes => nodes.filter(n => n.scrollWidth > n.clientWidth + 1).map(n => n.innerText)"
        )
