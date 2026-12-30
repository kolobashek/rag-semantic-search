"""Printing respects the live employee filter across all pages and the nested payslip search."""

from pathlib import Path

import pytest
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_employee_access_browser import sign_in

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_pay_reports import find_payslips, print_keys, render

MONTH = "2026-03"
TARGET = "Семёнов Пётр"
OTHER_GROUP = "Семёнов Игнат"
OTHER_DAY = "Семёнов Лев"
USER = "print-dispatch"


@pytest.fixture(scope="module")
def payroll_office(office):
    _, _, auth, password = office
    assert auth.admin_create_user(username=USER, password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_delegate(USER, organization_id="north", enabled=True)
    token = auth.create_session(username=USER)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    payroll = MonthlyPayroll(journal)
    group = next(r for r in journal.driver_groups(token, "north") if r["id"] == "north:truck")
    keys = {}
    for name in [*(f"Листов {n:02}" for n in range(1, 11)), TARGET, OTHER_GROUP, OTHER_DAY]:
        day = 25 if name == OTHER_DAY else 15
        employee = journal.save_employee(token, organization_id="north", offline=True, create=True,
                                         display_name=name, pay_day=day)
        if name != OTHER_GROUP:
            journal.set_driver_group(token, "north", employee, group["id"], "2026-03-01")
        payroll.add_item(token, "north", MONTH, employee, "bonus", 100, "Тест")
        keys[name] = employee
    return payroll, (token, "north", MONTH), keys, group["name"]


def test_payslip_key_scope_order_and_search(payroll_office):
    payroll, args, keys, _ = payroll_office
    snapshot = payroll.sheet(*args)
    selected = {keys[k] for k in (TARGET, OTHER_DAY, "Листов 01")}
    ordered = print_keys(snapshot, 15, "name", selected)
    assert ordered == [keys["Листов 01"], keys[TARGET]]
    assert find_payslips(snapshot, ordered, "  ПЕТР   семе ") == [1]
    assert not find_payslips(snapshot, ordered, "Лев")
    with pytest.raises(ValueError, match="Нет сотрудников"):
        render(snapshot, "Журнал", MONTH, mode="slips", employees=set())
    html = render(snapshot, "Журнал", MONTH, day=15, mode="bundle", employees=selected)
    assert html.count('class="slip"') == 2 and "200.00" in html
    assert OTHER_DAY not in html and OTHER_GROUP not in html
    assert len(snapshot["people"]) == 13


def _download(page, dialog):
    with page.expect_download() as downloaded:
        dialog.get_by_role("button", name="Скачать", exact=True).click()
    return downloaded.value.path().read_text(encoding="utf-8")


def test_print_all_pages_with_filters_search_reset_and_no_partial_statement(office, pages, payroll_office):
    from playwright.sync_api import expect

    payroll, args, _, group = payroll_office
    _, url, _, password = office
    page, _ = pages
    sign_in(page, url, USER, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    desk.get_by_label("Расчётный месяц", exact=True).fill(MONTH)
    desk.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    expect(desk.get_by_role("row").filter(has_text=TARGET)).to_be_visible()
    day = desk.get_by_label("День выплаты", exact=True)
    day.click()
    page.get_by_role("option", name="15-го", exact=True).click()
    desk.get_by_role("button", name="Фильтр: Должность", exact=True).click()
    page.get_by_role("option", name=group, exact=True).click()
    desk.get_by_label("Строк на странице", exact=True).click()
    page.get_by_role("option", name="10", exact=True).click()
    expect(desk.get_by_text("1–10 из 11", exact=True)).to_be_visible()
    expect(desk.get_by_text("со всех страниц по фильтрам · 11 из 12", exact=False)).to_be_visible()
    dialog = page.get_by_role("dialog").last
    report = dialog.frame_locator("iframe")
    for button in ("Ведомость", "Все квитки", "Комплект на утверждение"):
        desk.get_by_role("button", name=button, exact=True).click()
        expect(report.locator("body")).to_contain_text(TARGET)
        source = _download(page, dialog)
        assert TARGET in source and "Листов 01" in source
        assert OTHER_DAY not in source and OTHER_GROUP not in source
        assert "Ведомость №" not in source and "Поиск по ФИО" not in source
        expect(report.locator("section.summary")).to_have_count(int(button != "Все квитки"))
        field = dialog.get_by_label("Поиск по ФИО", exact=True)
        if button == "Ведомость":
            expect(field).to_have_count(0)
            assert "1100.00" in source
        else:
            expect(dialog).to_contain_text("Квитков 11 из 11")
            expect(report.locator(".slip:visible")).to_have_count(11)
            field.fill("Лев")
            expect(dialog).to_contain_text("Квитков 0 из 11")
            expect(dialog.get_by_role("button", name="Печать", exact=True)).to_be_disabled()
            expect(dialog.get_by_role("button", name="Скачать", exact=True)).to_be_disabled()
            field.fill("пЕтр Семе")
            expect(dialog).to_contain_text("Квитков 1 из 11")
            expect(report.locator("section:visible")).to_have_count(1)
            expect(report.locator(".slip:visible")).to_contain_text(TARGET)
            html = _download(page, dialog)
            assert TARGET in html and "Листов" not in html and "Сводная ведомость" not in html
            assert OTHER_DAY not in html and OTHER_GROUP not in html and "Поиск по ФИО" not in html
            # Intercept the iframe's print call. Never open the physical printer dialog.
            frame = dialog.locator("iframe")
            frame.evaluate("""frame => { frame.contentWindow.print = () => {
                frame.dataset.printed = frame.contentDocument.body.innerText;
            }; }""")
            dialog.get_by_role("button", name="Печать", exact=True).click()
            page.wait_for_function("() => document.querySelector('iframe[data-printed]')")
            printed = frame.get_attribute("data-printed")
            assert TARGET in printed and "Листов" not in printed and "Сводная ведомость" not in printed
            assert "Поиск по ФИО" not in printed
            dialog.get_by_role("button", name="Сбросить", exact=True).click()
            expect(report.locator(".slip:visible")).to_have_count(11)
            expect(report.locator(".summary:visible")).to_have_count(int(button == "Комплект на утверждение"))
        dialog.get_by_role("button", name="Закрыть", exact=True).click()
        expect(dialog).to_be_hidden()
    assert not payroll.sheet(*args)["prints"]
    day.click()
    page.get_by_role("option", name="Уточнить", exact=True).click()
    for label in ("Ведомость", "Все квитки", "Комплект на утверждение"):
        expect(desk.get_by_role("button", name=label, exact=True)).to_be_disabled()


def test_new_employee_between_filter_and_preview_never_bypasses_selection(office, pages, payroll_office):
    from playwright.sync_api import expect

    payroll, args, keys, _ = payroll_office
    args = (*args[:2], "2026-04")
    payroll.add_item(*args, keys[TARGET], "bonus", 300, "Раньше")
    _, url, _, password = office
    page, _ = pages
    sign_in(page, url, USER, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    desk.get_by_label("Расчётный месяц", exact=True).fill(args[-1])
    desk.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    expect(desk.get_by_role("row").filter(has_text=TARGET)).to_be_visible()
    desk.get_by_role("button", name="Фильтр: Сотрудник", exact=True).click()
    page.get_by_role("option", name=TARGET, exact=True).click()
    expect(desk.get_by_role("button", name="Сбросить фильтры", exact=True)).to_be_visible()
    payroll.add_item(*args, keys[OTHER_GROUP], "bonus", 500, "Позже")
    slips = desk.get_by_role("button", name="Все квитки", exact=True)
    slips.click()
    expect(page.get_by_text("Расчёт изменился. Проверьте суммы и откройте печать заново.")).to_be_visible()
    expect(page.locator("iframe")).to_have_count(0)
    expect(desk.get_by_text("по фильтрам · 1 из 2", exact=False)).to_be_visible()
    slips.click()
    dialog = page.get_by_role("dialog").last
    expect(dialog).to_contain_text("Квитков 1 из 1")
    assert OTHER_GROUP not in dialog.locator("iframe").get_attribute("srcdoc")
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    desk.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    expect(desk.get_by_role("row").filter(has_text=OTHER_GROUP)).to_be_visible()
    desk.get_by_role("button", name="Комплект на утверждение", exact=True).click()
    expect(dialog).to_contain_text("Квитков 2 из 2")
    before = payroll.sheet(*args)["prints"]
    assert set(before[-1]["snapshot"]) == {keys[TARGET], keys[OTHER_GROUP]}
    dialog.get_by_label("Поиск по ФИО", exact=True).fill("петр")
    expect(dialog).to_contain_text("Квитков 1 из 2")
    assert OTHER_GROUP not in _download(page, dialog)
    assert payroll.sheet(*args)["prints"] == before
