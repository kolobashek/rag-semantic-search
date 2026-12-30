"""Correct an issued advance through the payroll journal on an isolated database."""

from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal


def test_advance_payday_move_history_and_cancellation(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    auth.set_payroll_owner(ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    payroll = MonthlyPayroll(journal)
    scope = token, "north"
    name = "Соколов Андрей Олегович"
    key = journal.save_employee(token, offline=True, create=True, display_name=name,
                                organization_id="north", categories=["truck"], pay_day=25)
    for month in ("2024-10", "2024-11"):
        payroll.add_item(*scope, month, key, "bonus", 9000, "test")
    payroll.record_advance(*scope, key, "2024-11-22", 5000, day=25, channel="advance",
                           receipt_key="first", basis="РКО № 18")
    sign_in(page, url, ADMIN, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    view = page.locator(".rag-payroll-view")
    period = view.get_by_label("Расчётный месяц", exact=True)
    period.fill("2024-11")
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    view.get_by_role("tab", name="Авансы", exact=True).click()
    row = view.get_by_role("row").filter(has_text=name)
    row.get_by_role("cell", name="25.11.2024", exact=True).dblclick()
    form = page.get_by_role("dialog").filter(has_text="Изменить аванс")
    issued = form.get_by_label("Дата выдачи", exact=True)
    month = form.get_by_label("Расчётный месяц", exact=True)
    payday = form.get_by_label("Дата выплаты", exact=True)
    save = form.get_by_role("button", name="Сохранить изменения", exact=True)
    expect(issued).to_have_value("2024-11-22")
    expect(month).to_have_value("2024-10")
    expect(payday).to_have_value("2024-11-25")
    payday.fill("2024-11-27")
    save.click()
    expect(row).to_contain_text("27.11.2024")
    expect(row.get_by_role("cell", name="10.2024", exact=True)).to_be_visible()
    assert payroll.sheet(*scope, "2024-10")["people"][key]["due"] == 400000

    # The grouped journal uses a custom table body. Its selection must reopen the latest revision.
    view.get_by_role("switch", name="По должностям", exact=True).click()
    expect(view.locator(".rag-list-group:visible")).to_have_count(1)
    row.get_by_role("checkbox").click()
    edit = view.get_by_role("button", name="Изменить аванс", exact=True)
    edit.click()
    expect(payday).to_have_value("2024-11-27")
    expect(form.get_by_label("Основание", exact=True)).to_have_value("РКО № 18")
    month.fill("2024-11")
    expect(payday).to_have_value("2024-12-25")
    issued.fill("2024-12-03")
    payday.fill("2024-12-24")
    form.get_by_label("Сумма, ₽", exact=True).fill("4200,50")
    form.get_by_text("На карту", exact=True).click()
    form.get_by_label("Основание", exact=True).fill("Ведомость № 24")
    form.get_by_label("Причина исправления", exact=True).fill("Сверка с ведомостью")
    preview = form.get_by_role("status")
    for text in ("5000.00", "10.2024", "4200.50", "11.2024", "24.12.2024"):
        expect(preview).to_contain_text(text)
    card = form.locator(".q-card").first
    page.set_viewport_size({"width": 390, "height": 844})
    assert card.evaluate("e => e.scrollWidth <= e.clientWidth + 1 && e.getBoundingClientRect().right <= innerWidth")
    page.set_viewport_size({"width": 1280, "height": 800})
    save.click()
    expect(period).to_have_value("2024-12")
    expect(row).to_have_count(1)
    for text in ("03.12.2024", "11.2024", "24.12.2024", "Аванс на карту", "4200.50"):
        expect(row.get_by_role("cell", name=text, exact=True)).to_be_visible()
    assert payroll.sheet(*scope, "2024-10")["people"][key]["due"] == 900000
    assert payroll.sheet(*scope, "2024-11")["people"][key]["due"] == 479950

    row.get_by_role("checkbox").click()
    view.get_by_role("button", name="История", exact=True).click()
    history = page.get_by_role("dialog").filter(has_text="История аванса")
    for text in ("25.11.2024", "27.11.2024", "24.12.2024", "РКО № 18", "Ведомость № 24", "Сверка с ведомостью"):
        expect(history).to_contain_text(text)
    history.get_by_role("button", name="Закрыть", exact=True).click()
    view.get_by_role("button", name="Отменить аванс", exact=True).click()
    page.get_by_role("dialog").get_by_role("button", name="Отменить запись").click()
    expect(row).to_contain_text("Отменён")
    assert payroll.sheet(*scope, "2024-11")["people"][key]["due"] == 900000
    row.get_by_role("cell", name="24.12.2024", exact=True).dblclick()
    expect(history).to_contain_text("Сверка с ведомостью")
    history.get_by_role("button", name="Закрыть", exact=True).click()
    expect(edit).to_be_disabled()
