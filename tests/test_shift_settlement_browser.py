"""Pay a selected employee through their last day without closing the monthly ledger."""

from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_settlement import _dates


def test_settlement_initial_date():
    person = dict(employment_periods=[])
    today = date(2024, 3, 5)
    assert _dates(person, "2024-02", today) == ("2024-02-01", "2024-02-29", "2024-02-29")
    assert _dates(person, "2024-03", today)[2] == "2024-03-05"
    assert _dates(person, "2024-04", today)[2] == "2024-04-01"
    person["employment_periods"] = [dict(dismissed_on="2024-02-11"), dict(dismissed_on="")]
    assert _dates(person, "2024-02", today)[2] == "2024-02-11"


def test_dismissal_date_preview_cash_card_archive_and_monthly_balance(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    auth.set_payroll_owner(ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    service = MonthlyPayroll(journal)
    period = token, "north", "2024-04"
    name = "Проверка расчёта"
    key = journal.save_employee(token, offline=True, create=True, display_name=name, organization_id="north")
    service.set_pay_method(*period, key, "hour", 300)
    for day, hours in (("2024-04-04", 5), ("2024-04-15", 2)):
        shift = journal.save(token, dict(organization_id="north", organization=ORG, work_date=day,
                                          entry_type="attendance", shift_number=1, employee=key, hours=hours))
        journal.transition(token, shift["id"], shift["revision"], "approved")
    sign_in(page, url, ADMIN, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Расчётный месяц", exact=True).fill(period[2])
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    row = view.get_by_role("row").filter(has_text=name).filter(has_text="За час")
    expect(row).to_contain_text("2100.00")
    modal = page.get_by_role("dialog").first
    child = page.get_by_role("dialog").last

    def open_form():
        row.get_by_role("checkbox").click()
        view.get_by_role("button", name="Рассчитать на дату", exact=True).click()
        modal.get_by_label("Дата увольнения", exact=True).fill("2024-04-04")
        expect(modal).to_contain_text("после выбранной даты (1)")

    def pay(channel, amount):
        modal.get_by_role("button", name="Записать выплату", exact=True).click()
        expect(child.get_by_label("Дата выплаты", exact=True)).to_have_value("2024-04-04")
        child.get_by_role("radio", name=channel, exact=True).click()
        confirm = child.get_by_role("button", name="Подтвердить выплату", exact=True)
        checkbox = child.get_by_role("checkbox")
        expect(confirm).to_be_disabled()
        checkbox.click()
        child.get_by_label("Фактическая сумма, ₽", exact=True).fill(amount)
        expect(confirm).to_be_disabled()
        checkbox.click()
        confirm.click()
        expect(modal).to_have_count(0)

    open_form()
    expect(modal).to_contain_text("1500.00 ₽")
    modal.get_by_role("button", name="Квиток на дату", exact=True).click()
    expect(child.frame_locator("iframe").locator("body")).to_contain_text("1500.00")
    child.get_by_role("button", name="Закрыть", exact=True).click()
    assert not service.sheet(*period)["settlements"]
    pay("На карту", "1000")
    expect(row).to_contain_text("К доплате")
    expect(row).to_contain_text("1100.00")
    expect(row).to_contain_text("1000.00")
    open_form()
    expect(modal).to_contain_text("500.00 ₽")
    pay("Наличными", "500")
    expect(row).to_contain_text("600.00")
    expect(row).to_contain_text("1500.00")
    open_form()
    expect(modal.get_by_role("button", name="Записать выплату", exact=True)).to_be_disabled()
    entries = service.sheet(*period)["settlements"]
    receipt = next(r["id"] for r in entries if r["channel"] == "card")
    modal.get_by_role("button", name=f"Квиток №{receipt}", exact=True).click()
    expect(child.frame_locator("iframe").locator("body")).to_contain_text("Остаток после выплаты")
    with page.expect_download() as downloaded:
        child.get_by_role("button", name="Скачать", exact=True).click()
    archive = downloaded.value.path().read_text(encoding="utf-8")
    assert "Архив расчёта" in archive and "1000.00" in archive and "500.00" in archive
    assert service.sheet(*period)["people"][key]["due"] == 60000
    child.get_by_role("button", name="Закрыть", exact=True).click()
    modal.get_by_role("button", name="Закрыть", exact=True).click()
    view.get_by_role("tab", name="Начисления и удержания", exact=True).click()
    view.get_by_role("button", name="Добавить операцию", exact=True).click()
    modal.get_by_label("Вид операции", exact=True).click()
    page.get_by_role("option", name="Расчёт при увольнении · Начисление", exact=True).click()
    expect(modal).to_contain_text("Эта операция увеличит начисления")
    expect(modal).to_contain_text("Рассчитать на дату")
