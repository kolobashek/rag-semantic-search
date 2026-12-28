"""Compact journal and full table share actions and selection at handset widths."""

from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_mobile_cards_keep_identity_selection_and_waybill(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    name = "Петров Евгений Андреевич"
    journal.save_reference(token, "equipment", "Самосвал 25", organization_id="north",
                           equipment_category="truck", licence_kind="road", licence_mark="C")
    person = journal.save_employee(token, organization_id="north", create=True, offline=True, display_name=name,
                                   categories=["truck"],
                                   licences={"road": dict(marks=["C"], since="2001-01-01", until="2090-01-01")})
    data = dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                employee=person, workplace="Участок 6")
    shift = journal.save(token, dict(data, shift_number=1, equipment="Самосвал 25", hours=7,
                                     waybill_number="ПЛ-256"))
    journal.save(token, dict(data, shift_number=2, entry_type="attendance", repair_hours=2))
    pending = journal.save(token, dict(data, shift_number=3, equipment="Самосвал 25", hours=3))
    journal.transition(token, pending["id"], pending["revision"], "submitted")
    for company in (ORG, "Прокат"):
        journal.save_reference(token, "organization", company, organization_id="north")
    provider = next(r["id"] for r in journal.references(token) if r["name"] == "Прокат")
    journal.save_employment(token, organization_id="north", employee=person, employer_id=provider,
                            hired_on="2020-01-01")
    journal.bind_rental(token, [(shift["id"], shift["revision"])], provider)
    page.set_viewport_size({"width": 390, "height": 844})
    sign_in(page, url, ADMIN, password)
    cards = page.locator(".rag-shift-card")
    vehicle = cards.filter(has_text="ПЛ-256")
    attendance = cards.filter(has_text="Ремонт")
    expect(cards).to_have_count(3)
    for text in (name, "Участок 6", "7 ч", "Самосвал 25", "Черновик", "Аренда"):
        expect(vehicle).to_contain_text(text)
    expect(attendance).to_contain_text("Явка без техники · Участок 6")
    expect(attendance).to_contain_text("Ремонт 2 ч")
    expect(attendance.get_by_role("button", name="Открыть путевой лист")).to_have_count(0)
    expect(cards.filter(has_text="На проверке")).to_contain_text("Оформить")
    page.screenshot(path=tmp_path / "mobile-cards.png", style=".q-notification { visibility: hidden }")

    def button(label):
        return page.get_by_role("button", name=label, exact=True)

    dialog = page.get_by_role("dialog").last
    button("Фильтры").click()
    expect(dialog.get_by_role("button", name="Применить фильтры")).to_be_visible()
    button("Закрыть фильтры").click()
    expect(dialog).to_be_hidden()
    page.set_viewport_size({"width": 360, "height": 780})
    button("Сменить цветовую тему").click()
    page.mouse.move(1, 200)
    expect(page.locator("body.body--dark")).to_be_visible()
    expect(page.locator("#rag-global-busy.show")).to_have_count(0)
    page.screenshot(path=tmp_path / "mobile-360.png", style=".q-notification { visibility: hidden }")
    sort_toggle = page.locator(".rag-mobile-order")
    sort_toggle.click()
    expect(sort_toggle).to_have_attribute("aria-expanded", "true")
    button("Добавить сортировку").click()
    page.locator(".q-menu:visible").get_by_text("Смена", exact=True).click()
    expect(sort_toggle).to_contain_text("Сортировка · 1")
    page.locator(".rag-sort-chip").get_by_text("1. Смена", exact=True).click()
    expect(cards.first).to_contain_text("Смена 3")
    button("Убрать сортировку: Смена").click()
    expect(cards.first).to_contain_text("Смена 1")
    sort_toggle.click()
    expect(sort_toggle).to_have_attribute("aria-expanded", "false")
    expect(button("Добавить сортировку")).to_be_hidden()
    pending_card = cards.filter(has_text="На проверке")
    expect(pending_card.locator(".rag-shift-rental")).to_have_count(0)
    pending_card.get_by_role("button", name="Проверить аренду").click()
    expect(dialog).to_contain_text("Прокат")
    expect(dialog.get_by_role("button", name="В черновик", exact=True)).to_be_visible()
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    expect(dialog).to_be_hidden()
    button("Открыть путевой лист ПЛ-256").click()
    expect(dialog).to_contain_text("Путевой лист")
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    expect(dialog).to_be_hidden()
    menu = page.locator(".rag-journal-menu:visible")
    button(f"Действия со сменой №{shift['id']}").click()
    expect(menu).to_contain_text("Открыть путевой лист")
    menu.get_by_role("button", name="Выбрать смену").click()
    expect(menu).to_be_hidden()
    expect(vehicle.get_by_role("checkbox")).to_be_checked()
    expect(page.get_by_text("Выбрано: 1", exact=False)).to_be_visible()
    button("Полная таблица").click()
    expect(cards).to_have_count(0)
    row = page.locator(".rag-shift-journal tbody tr").filter(has_text="ПЛ-256")
    expect(row.get_by_role("checkbox")).to_be_checked()
    button("Компактный список").click()
    expect(vehicle.get_by_role("checkbox")).to_be_checked()
    vehicle.get_by_role("checkbox").click()
    expect(vehicle.get_by_role("checkbox")).not_to_be_checked()
    pending_card.get_by_role("button", name="Действия со сменой").click()
    expect(menu).to_contain_text("Проверить аренду")
    expect(menu).to_contain_text("Оформить путевой лист")
    expect(menu).to_be_in_viewport(ratio=1)
    menu.get_by_role("button", name="Открыть смену").click()
    expect(dialog).to_contain_text(f"Смена №{pending['id']}")
    button("Закрыть карточку").click()
    expect(dialog).to_be_hidden()
    page.set_viewport_size({"width": 1050, "height": 700})
    expect(row).to_be_visible()
    expect(button("Полная таблица")).to_be_hidden()
    page.set_viewport_size({"width": 320, "height": 700})
    expect(vehicle).to_be_visible()
    assert cards.evaluate_all("""items => items.every(item =>
        item.getBoundingClientRect().right <= innerWidth && item.scrollWidth <= item.clientWidth + 1)""")
    button(f"Открыть смену №{shift['id']}").click()
    expect(dialog).to_contain_text(f"Смена №{shift['id']}")
