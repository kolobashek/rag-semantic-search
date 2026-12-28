"""Exercise the actual NiceGUI form and private downloads on an isolated database."""

from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_shift_pay_import import NAME, TEAM, export

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal


def test_1c_ui_preview_and_commit(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    auth.set_payroll_owner(ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    journal.save_reference(token, "organization", TEAM, organization_id="north")
    employer = next(r["id"] for r in journal.references(token) if r["name"] == TEAM)
    journal.save_employee(token, offline=True, create=True, display_name=NAME, organization_id="north",
                          categories=["truck"], hire_date="2024-01-01", employer_id=employer)
    sign_in(page, url, ADMIN, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    # Select the period before the organization. Otherwise a delayed response
    # for the current month can disable the import button during the click.
    desk.get_by_label("Расчётный месяц", exact=True).fill("2024-10")
    desk.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    desk.get_by_role("tab", name="Начисления и удержания").click()
    import_payments = desk.get_by_role("button", name="Выплаты из 1С")
    expect(import_payments).to_be_enabled(timeout=15000)
    import_payments.click()
    child = page.get_by_role("dialog").filter(has_text="Выплаты из 1С · 10.2024")
    expect(child).to_be_visible()
    child.locator("input[type=file]").set_input_files(
        {"name": "1c.xlsx", "buffer": export(), "mimeType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"})
    expect(child.get_by_text("Выбрано: 2 · вычесть 1100.00 ₽")).to_be_visible()
    child.get_by_role("button", name="Фильтр: Выплата", exact=True).click()
    page.get_by_role("option", name="Аванс на карту", exact=True).click()
    expect(child.get_by_role("button", name="Учесть в расчёте")).to_be_disabled()
    child.get_by_role("row").filter(has_text="Аванс на карту").get_by_role("checkbox").click()
    expect(child.get_by_text("Выбрано: 1 · вычесть 100.00 ₽")).to_be_visible()
    child.get_by_role("checkbox", name="Включить исполнительные листы").click()
    expect(child.get_by_text("Выбрано: 3 · вычесть 1120.00 ₽")).to_be_visible()
    child.get_by_role("button", name="Учесть в расчёте").click()
    expect(desk.get_by_role("row").filter(has_text=NAME)).to_have_count(3)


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
    for n in range(12):
        name = f"Проверкин{n:02d} Иван Иванович"
        journal.save_employee(token, offline=True, create=True, display_name=name, organization_id="north",
                              categories=["truck"], hire_date="2024-01-01", employer_id=employer)
        sheet.append([name, 1000, 100, 1100])
    sheet.append(["Итого", 12000, 1200, 13200])
    content = BytesIO()
    book.save(content)

    sign_in(page, url, ADMIN, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    desk.get_by_label("Расчётный месяц", exact=True).fill("2024-10")
    desk.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    desk.get_by_role("tab", name="Начисления и удержания").click()
    desk.get_by_role("button", name="Выплаты из 1С").click()
    child = page.get_by_role("dialog").filter(has_text="Выплаты из 1С · 10.2024")
    child.locator("input[type=file]").set_input_files({
        "name": "team.xlsx", "buffer": content.getvalue(),
        "mimeType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    })
    expect(child.get_by_text("Выбрано: 10 · вычесть 5500.00 ₽ · на этой странице")).to_be_visible()
    child.get_by_role("button", name="Выбрать все 24", exact=True).click()
    expect(child.get_by_text("Выбрано: 24 · вычесть 13200.00 ₽ · все строки")).to_be_visible()
    child.get_by_role("button", name="Следующая страница").click()
    expect(child.get_by_role("button", name="Учесть в расчёте")).to_be_disabled()
    child.get_by_role("button", name="Фильтр: Выплата", exact=True).click()
    page.get_by_role("option", name="Зарплата на карту", exact=True).click()
    child.get_by_role("button", name="Выбрать все 12", exact=True).click()
    expect(child.get_by_text("Выбрано: 12 · вычесть 12000.00 ₽ · все по фильтру")).to_be_visible()
    child.get_by_role("button", name="Учесть в расчёте").click()
    rows = desk.get_by_role("row").filter(has_text="Проверкин")
    expect(rows.filter(has_text="Зарплата на карту")).to_have_count(12)
    expect(rows.filter(has_text="Аванс на карту")).to_have_count(0)


def test_payroll_cash_partial_supplement_and_void(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    auth.set_payroll_owner(ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    service = MonthlyPayroll(journal)
    name = "Тест наличных"
    key = journal.save_employee(token, offline=True, create=True, display_name=name, organization_id="north",
                                categories=["office"])
    period = token, "north", "2024-08"
    service.add_item(*period, key, "bonus", 1500, "test")
    sign_in(page, url, ADMIN, password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    child = page.get_by_role("dialog").last
    desk.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    desk.get_by_label("Расчётный месяц", exact=True).fill("2024-08")
    row = desk.get_by_role("row").filter(has_text=name).filter(has_text="По тарифам")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Записать выдачу", exact=True).click()
    field = child.get_by_label("Фактическая сумма, ₽", exact=True)
    expect(field).to_have_value("1500.00")
    field.fill("1000,50")
    child.get_by_role("button", name="Подтвердить выдачу").click()
    expect(row).to_contain_text("К доплате")
    expect(row).to_contain_text("499.50")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Записать доплату").click()
    expect(field).to_have_value("499.50")
    child.get_by_role("button", name="Подтвердить выдачу").click()
    expect(row).to_contain_text("Рассчитан")
    desk.get_by_role("tab", name="Выдачи и возвраты").click()
    extra = desk.get_by_role("row").filter(has_text="Доплата").filter(has_text=name)
    expect(desk.get_by_text("выдано наличными: 1500.00 ₽", exact=False)).to_be_visible()
    desk.get_by_role("button", name="Фильтр: Операция", exact=True).click()
    page.get_by_role("option", name="Доплата", exact=True).click()
    expect(desk.get_by_text("выдано наличными: 499.50 ₽", exact=False)).to_be_visible()
    extra.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Отменить запись").click()
    child.get_by_label("Причина отмены").fill("Тест отмены")
    child.get_by_role("button", name="Подтвердить отмену").click()
    expect(extra).to_contain_text("Тест отмены")
    desk.get_by_role("tab", name="Предварительный расчёт").click()
    expect(row).to_contain_text("К доплате")
    assert service.sheet(*period)["people"][key]["due"] == 49950


def test_employee_advance_statement_and_stop(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    auth.set_payroll_owner(ADMIN)
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    child = page.get_by_role("dialog").last
    desk.get_by_role("tab", name="Сотрудники").click()
    desk.get_by_role("button", name="Добавить сотрудника").click()
    person = "Тест выдачи"
    child.get_by_label("ФИО", exact=True).fill(person)
    child.get_by_label("День выплаты зарплаты", exact=True).click()
    page.get_by_role("option", name="25-го", exact=True).click()
    child.get_by_role("button", name="Сохранить", exact=True).click()
    desk.get_by_role("row").filter(has_text=person).wait_for()
    desk.get_by_role("button", name="Закрыть", exact=True).click()
    service = MonthlyPayroll(WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth))
    token = auth.create_session(username=ADMIN)
    employee = next(k for k, v in service.employees(token, "north").items() if v == person)
    assert service.card_days(token, employee)["north"] == 25
    service.add_item(token, "north", "2024-12", employee, "bonus", 2000, "test")
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    desk = page.locator(".rag-payroll-view")
    scope = desk.get_by_label("Организация журнала", exact=True)
    scope.click()
    page.get_by_role("option", name=ORG, exact=True).click()
    desk.get_by_role("tab", name="Авансы", exact=True).click()
    desk.get_by_role("button", name="Добавить аванс", exact=True).click()
    child.get_by_label("Сотрудник", exact=True).click()
    page.get_by_role("option", name=person, exact=True).click()
    child.get_by_label("Дата выдачи", exact=True).fill("2024-12-25")
    child.get_by_label("Сумма, ₽", exact=True).fill("1500,50")
    expect(child.get_by_text("Вычесть из зарплаты за 12.2024 · выплата 25.01.2025")).to_be_visible()
    child.get_by_role("button", name="Записать аванс", exact=True).click()
    receipts = desk.get_by_role("row").filter(has_text=person)
    receipt = receipts.filter(has_text="Аванс наличными")
    calculated = receipts.filter(has_text="По тарифам")
    expect(receipt).to_contain_text("1500.50")
    expect(receipt.get_by_role("cell", name="12.2024", exact=True)).to_be_visible()
    desk.get_by_role("tab", name="Предварительный расчёт").click()
    expect(calculated).to_contain_text("499.50")
    desk.get_by_label("День выплаты", exact=True).click()
    page.get_by_role("option", name="15-го", exact=True).click()
    expect(calculated).to_have_count(0)
    desk.get_by_label("День выплаты", exact=True).click()
    page.get_by_role("option", name="25-го", exact=True).click()
    calculated.get_by_role("checkbox").click()
    for button in ("Квиток", "Ведомость", "Все квитки", "Комплект на утверждение"):
        desk.get_by_role("button", name=button, exact=True).click()
        frame = child.frame_locator("iframe")
        expect(frame.locator("section")).to_have_count(2 if button == "Комплект на утверждение" else 1)
        expect(frame.locator("body")).to_contain_text("499.50")
        expect(child.get_by_role("button", name="Печать", exact=True)).to_be_enabled()
        with page.expect_download() as download:
            child.get_by_role("button", name="Скачать", exact=True).click()
        html = download.value.path().read_text(encoding="utf-8")
        assert person in html and "499.50" in html and "1500.50" in html
        child.get_by_role("button", name="Закрыть", exact=True).click()
    desk.get_by_role("tab", name="Авансы", exact=True).click()
    receipt.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Отменить аванс").click()
    child.get_by_role("button", name="Отменить запись").click()
    expect(receipt).to_contain_text("Отменён")
    desk.get_by_role("tab", name="Предварительный расчёт").click()
    expect(calculated).to_contain_text("2000.00")
    expect(desk.get_by_text("изменилось строк: 1", exact=False)).to_be_visible()
    desk.get_by_role("button", name="Ведомость", exact=True).click()
    expect(child.frame_locator("iframe").locator("body")).to_contain_text("2000.00")
    service.add_item(token, "north", "2024-12", employee, "bonus", 7, "test change")
    child.get_by_role("button", name="Скачать", exact=True).click()
    expect(page.get_by_text("Расчёт изменился. Проверьте суммы и откройте печать заново.")).to_be_visible()
    expect(calculated).to_contain_text("2007.00")
