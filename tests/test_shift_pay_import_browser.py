"""Multi-page 1C payments use a separate temporary directory from the other browser tests."""

from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal


def test_1c_select_all_applies_only_to_the_filtered_rows(office, pages):
    from io import BytesIO

    from openpyxl import Workbook
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    auth.set_payroll_owner(ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    company = "Тест нескольких страниц"
    journal.save_reference(token, "organization", company, organization_id="north")
    employer = next(r["id"] for r in journal.references(token) if r["name"] == company)
    book = Workbook()
    sheet = book.active
    sheet.append(["Организация", company])
    sheet.append(["Месяц", "Октябрь 2024"])
    sheet.append(["Сотрудник", "Выплата зарплаты", "Выплата аванса", "Всего включено в ведомости"])
    for n in range(24):
        name = f"Проверкин{n:02d} Иван Иванович"
        journal.save_employee(token, offline=True, create=True, display_name=name, organization_id="north",
                              categories=["truck"], hire_date="2024-01-01", employer_id=employer)
        sheet.append([name, 1000, 100, 1100])
    sheet.append(["Итого", 24000, 2400, 26400])
    content = BytesIO()
    book.save(content)

    sign_in(page, url, ADMIN, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    desk.get_by_label("Расчётный месяц", exact=True).fill("2024-10")
    desk.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    desk.get_by_role("tab", name="Начисления и удержания").click()
    child = page.get_by_role("dialog").filter(has_text="Выплаты из 1С · 10.2024")

    def upload():
        desk.get_by_role("button", name="Выплаты из 1С").click()
        child.locator("input[type=file]").set_input_files({
            "name": "team.xlsx", "buffer": content.getvalue(),
            "mimeType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        })

    def imported():
        rows = MonthlyPayroll(journal).sheet(token, "north", "2024-10")["items"]
        return [r for r in rows if r["name"].startswith("Проверкин")]

    upload()
    expect(child.get_by_text("Выбрано 48 из 48 · вычесть 26400.00 ₽")).to_be_visible()
    child.get_by_role("button", name="Следующая страница").click()
    advance = child.get_by_role("row").filter(has_text="Проверкин05").filter(has_text="Аванс на карту")
    expect(advance.get_by_role("checkbox")).to_be_checked()
    advance.get_by_role("checkbox").click()
    expect(child.get_by_text("Выбрано 47 из 48 · вычесть 26300.00 ₽")).to_be_visible()
    child.get_by_role("button", name="Предыдущая страница").click()
    expect(child.get_by_text("Выбрано 47 из 48 · вычесть 26300.00 ₽")).to_be_visible()
    child.get_by_role("button", name="Следующая страница").click()
    expect(advance.get_by_role("checkbox")).not_to_be_checked()
    child.get_by_role("button", name="Снять выбор", exact=True).click()
    expect(child.get_by_role("button", name="Учесть в расчёте")).to_be_disabled()
    child.get_by_role("button", name="Выбрать все 48", exact=True).click()
    expect(child.get_by_text("Выбрано 48 из 48 · вычесть 26400.00 ₽")).to_be_visible()
    child.get_by_role("button", name="Фильтр: Выплата", exact=True).click()
    page.get_by_role("option", name="Зарплата на карту", exact=True).click()
    expect(child.get_by_text("Выбрано 24 из 48 · вычесть 24000.00 ₽")).to_be_visible()
    child.get_by_role("button", name="Снять выбор", exact=True).click()
    child.get_by_role("button", name="Выбрать все 24 по фильтру", exact=True).click()
    expect(child.get_by_text("Останется без зачёта 24 · фильтром скрыто 24")).to_be_visible()
    child.get_by_role("button", name="Учесть в расчёте").click()
    prompt = page.get_by_role("dialog").filter(has_text="Учесть часть выплат?")
    expect(prompt).to_contain_text("Останется без зачёта 24 на сумму 2400.00 ₽")
    prompt.get_by_role("button", name="Вернуться к выбору").click()
    expect(prompt).to_be_hidden()
    assert not imported()
    child.get_by_role("button", name="Учесть в расчёте").click()
    prompt.get_by_role("button", name="Учесть выбранные").click()
    expect(child).to_be_hidden()
    assert [r["type_id"] for r in imported()] == ["card_salary"] * 24
    upload()
    expect(child.get_by_text("Выбрано 24 из 24 · вычесть 2400.00 ₽")).to_be_visible()
    expect(child).to_contain_text("пропущено: 24")
    child.get_by_role("button", name="Учесть в расчёте").click()
    expect(child).to_be_hidden()
    assert sorted(r["type_id"] for r in imported()) == ["card_advance"] * 24 + ["card_salary"] * 24
    upload()
    expect(child).to_contain_text("к зачёту: 0 · пропущено: 48")
    expect(child.get_by_role("button", name="Учесть в расчёте")).to_be_disabled()
    assert len(imported()) == 48
