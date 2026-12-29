"""Payroll tables use the same controls as the dispatch journal."""

from pathlib import Path

from test_employee_access_browser import ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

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


def test_repair_group_rate_and_payroll_filter(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    assert auth.admin_create_user(username="repair-manager", password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_delegate("repair-manager", organization_id="north", enabled=True)
    token = auth.create_session(username="repair-manager")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    groups = journal.driver_groups(token, "north")
    group = next(r for r in groups if "самосвал" in r["name"].casefold())
    cars = next(r for r in groups if "легковых" in r["name"].casefold())
    since = "2026-03-01"
    for name in ("Иванов Тест", "Петров Тест"):
        driver = journal.save_employee(token, organization_id="north", offline=True, create=True, display_name=name)
        if name == "Иванов Тест":
            journal.set_driver_group(token, "north", driver, group["id"], since)
        else:
            journal.set_driver_group(token, "north", driver, cars["id"], since)
            journal.set_driver_group(token, "north", driver, "", "2026-03-16", previous=cars["id"])
        row = journal.save(token, dict(organization_id="north", organization=ORG, work_date="2026-03-12",
                                      entry_type="attendance", shift_number=1, employee=driver, equipment="",
                                      workplace="База", hours=0, repair_hours=2))
        journal.transition(token, row["id"], row["revision"], "approved")
    MonthlyPayroll(journal).save_time_rate(token, "north", code="repair", target="pay", unit="hour", since=since, price=210)
    sign_in(page, url, "repair-manager", password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    desk.get_by_label("Расчётный месяц", exact=True).fill("2026-03")
    desk.get_by_role("tab", name="Тарифы", exact=True).click()
    expect(desk.get_by_role("button", name="Группы водителей", exact=True)).to_be_enabled()
    expect(desk.get_by_role("cell", name="Все группы", exact=True)).to_be_visible()
    desk.get_by_role("button", name="Новый тариф", exact=True).click()
    dialog = page.get_by_role("dialog").first
    selector = dialog.get_by_label("Группа водителей", exact=True)
    expect(selector).to_be_hidden()
    dialog.get_by_role("button", name="Ремонт", exact=True).click()
    selector.click()
    page.get_by_role("option", name=group["name"], exact=True).click()
    dialog.get_by_role("button", name="Работа", exact=True).click()
    expect(selector).to_be_hidden()
    dialog.get_by_role("button", name="Ремонт", exact=True).click()
    expect(selector).to_have_value(group["name"])
    dialog.get_by_label("Ставка, ₽ за единицу", exact=True).fill("355")
    dialog.get_by_role("button", name="Сохранить тариф", exact=True).click()
    rate = desk.get_by_role("row").filter(has_text=group["name"])
    expect(rate).to_contain_text("355.00")
    rate.get_by_role("cell", name="355.00", exact=True).dblclick()
    expect(selector).to_be_disabled()
    expect(selector).to_have_value(group["name"])
    dialog.get_by_label("Ставка, ₽ за единицу", exact=True).fill("360")
    dialog.get_by_role("button", name="Сохранить тариф", exact=True).click()
    expect(rate).to_contain_text("360.00")
    desk.get_by_role("tab", name="Часы и рейсы", exact=True).click()
    grouped = desk.get_by_role("row").filter(has_text="Иванов Тест")
    expect(grouped).to_contain_text(group["name"] + " · с 01.03.2026")
    expect(grouped).to_contain_text("720.00")
    other = desk.get_by_role("row").filter(has_text="Петров Тест")
    expect(other).to_contain_text(cars["name"])
    expect(other).to_contain_text("Все группы · с 01.03.2026")
    expect(other).to_contain_text("420.00")
    desk.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    expect(desk.get_by_role("button", name="Фильтр: Путевой лист", exact=True)).to_be_hidden()
    expect(desk.get_by_text("В списке указана группа на конец месяца.", exact=False)).to_be_visible()
    expect(grouped).to_contain_text(group["name"])
    expect(other).to_contain_text("Без группы")
    desk.get_by_role("switch", name="По группам", exact=True).click()
    headers = desk.locator(".rag-list-group:visible")
    expect(headers).to_have_count(2)
    expect(headers.filter(has_text="Без группы")).to_have_count(1)
    expect(headers.filter(has_text=group["name"])).to_have_count(1)
    desk.get_by_role("button", name="Фильтр: Группа водителей", exact=True).click()
    option = page.get_by_role("option", name=group["name"], exact=True)
    expect(option.locator(".rag-filter-count")).to_have_text("1")
    option.click()
    expect(headers).to_have_count(1)
    expect(grouped).to_be_visible()
    expect(other).to_have_count(0)
    expect(desk.get_by_text("Осталось выдать: 720.00 ₽", exact=False)).to_be_visible()
    page.set_viewport_size({"width": 390, "height": 844})
    toolbar = desk.locator(".rag-list-tools:visible")
    assert toolbar.evaluate("n => n.scrollWidth <= n.clientWidth + 1")
    grouped.get_by_role("checkbox").click()
    expect(desk.get_by_role("button", name="Квиток", exact=True)).to_be_enabled()
