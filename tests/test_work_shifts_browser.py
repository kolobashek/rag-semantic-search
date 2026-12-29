"""Check the shift editor against the organization permissions used by the journal."""

import re
from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal

TRUCK = dict(equipment_category="truck",licence_kind="road",licence_mark="C")
TRUCK_DOC = {"road":dict(marks=["C"],since="2020-01-01",until="2090-01-01")}


def test_org_shift_editor_uses_local_references_and_employee(office, pages):
    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for kind, name in [("equipment", "Машина Север"), ("workplace", "Склад Север")]:
        journal.save_reference(token, kind, name, organization_id="north",
                               **(dict(TRUCK, working_name="Синий") if kind=="equipment" else {}))
    assert auth.admin_create_user(username="local-driver", display_name="Водитель Севера", password=password,
                                  roles=["driver"], organization_id="north", must_change_password=False)
    journal.set_categories(token,"north","local-driver",["truck"],licences=TRUCK_DOC)
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    dialog = page.get_by_role("dialog")
    org = dialog.locator(".q-select").filter(has_text="Организация журнала")
    assert not org.is_visible()
    for label, option in [("Фактически отработал", "Водитель Севера"), ("Фактическая техника / госномер", "Машина Север"), ("Объект", "Склад Север")]:
        dialog.get_by_label(label,exact=True).click()
        if option == "Машина Север":
            dialog.get_by_label(label, exact=True).fill("синий")
            option = "Синий · Машина Север"
        page.get_by_role("option", name=option, exact=True).click()
    dialog.get_by_role("button", name="Сохранить", exact=True).click()
    dialog.wait_for(state="hidden")
    today = date.today().isoformat()
    rows = journal.list(token, date_from=today, date_to=today)["rows"]
    assert [(r["employee"], r["organization_id"], r["equipment"], r["workplace"]) for r in rows] == [
        ("local-driver", "north", "Машина Север", "Склад Север")
    ]


def test_changing_shift_company_rechecks_mixed_role_and_reference_options(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    assert auth.create_employee_organization(admin_username=root, organization_id="south", name="Южный филиал")["ok"]
    assert auth.admin_create_user(username="two-offices", display_name="Сотрудник двух филиалов",
                                  password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    assert auth.set_employee_org_roles(admin_username=root, username="two-offices", organization_id="south",
                                       roles=["driver"])["ok"]
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    root_token = auth.create_session(username=root)
    for org, item in [("north", "Север-101"), ("south", "Юг-202")]:
        journal.save_reference(root_token, "equipment", item, organization_id=org,**TRUCK)
        journal.set_categories(root_token,org,"two-offices",["truck"],licences=TRUCK_DOC)

    sign_in(page, url, "two-offices", password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    dialog = page.get_by_role("dialog")
    org = dialog.locator(".q-select").filter(has_text="Организация журнала")
    employee = dialog.locator(".q-select").filter(has=page.get_by_text("Фактически отработал",exact=True))
    equipment = dialog.locator(".q-select").filter(has_text="Фактическая техника / госномер")
    assert not dialog.get_by_role("button", name="Сохранить и отправить").is_enabled()
    for name, reference, forbidden, save_label, manages in [
        (ORG, "Север-101", "Юг-202", "Сохранить", True),
        ("Южный филиал", "Юг-202", "Север-101", "Сохранить и отправить", False),
    ]:
        org.click()
        page.get_by_role("option", name=name).click()
        if manages:
            expect(dialog.get_by_role("button", name="Сохранить черновик", exact=True)).to_be_visible()
            dialog.get_by_label("Фактически отработал", exact=True).click()
            page.get_by_role("option", name="Сотрудник двух филиалов", exact=True).click()
        expect(dialog.get_by_role("button", name=save_label, exact=True)).to_be_visible()
        assert ("q-field--disabled" not in employee.get_attribute("class")) == manages
        equipment.click()
        page.get_by_role("option", name=reference, exact=True).wait_for()
        assert not page.get_by_role("option", name=forbidden, exact=True).is_visible()
        page.get_by_role("option", name=reference, exact=True).click()


def test_hire_date_editor_targets_selected_organization(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    token = auth.create_session(username=root)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    driver = "dates-driver"
    assert auth.admin_create_user(username=driver, display_name="Водитель филиалов", password=password,
                                  roles=["driver"], must_change_password=False)
    assert auth.set_employee_org_roles(admin_username=root, username=driver, organization_id="north",
                                       roles=["driver"])["ok"]
    for org, day in (("default", "2024-01-15"), ("north", "2025-02-01")):
        assert auth.set_employee_hire_date(admin_username=root, username=driver, organization_id=org,
                                           hire_date=day)["ok"]
    journal.set_categories(token, "default", driver, ["truck"], licences=TRUCK_DOC)
    sign_in(page, url, root, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("tab", name="Сотрудники").click()
    row = desk.get_by_role("row").filter(has_text="Водитель филиалов")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника").click()
    page.get_by_role("button", name=ORG, exact=True).click()
    editor = page.get_by_role("dialog").last
    field = editor.get_by_label("Дата приёма", exact=True)
    expect(field).to_have_value("2025-02-01")
    field.fill("2025-02-03")
    editor.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("03.02.2025")
    expect(row).to_contain_text("15.01.2024")
    assert journal.qualifications(token, "default")[driver] == ["truck"]
    assert driver not in journal.qualifications(token, "north")


def test_offline_hire_date_in_directory(office, pages):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("tab", name="Сотрудники").click()
    desk.get_by_role("button", name="Добавить сотрудника").click()
    editor = page.get_by_role("dialog").last
    editor.get_by_label("ФИО", exact=True).fill("Сотрудник без логина")
    field = editor.get_by_label("Дата приёма", exact=True)
    expect(field).to_have_value("")
    field.fill("2025-03-15")
    editor.get_by_role("button", name="Сохранить", exact=True).click()
    row = desk.get_by_role("row").filter(has_text="Сотрудник без логина")
    expect(row).to_contain_text("15.03.2025")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника", exact=True).click()
    expect(field).to_have_value("2025-03-15")
    field.fill("")
    editor.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).not_to_contain_text("15.03.2025")


def test_directory_employer_follows_journal_and_requires_hire_date(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    token = auth.create_session(username=root)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for key, name in (("desk-east", "Восток"), ("desk-west", "Запад")):
        assert auth.create_employee_organization(admin_username=root, organization_id=key, name="Журнал " + name)["ok"]
        journal.save_reference(token, "organization", name, organization_id=key)
    sign_in(page, url, root, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("tab", name="Сотрудники").click()
    desk.get_by_role("button", name="Добавить сотрудника").click()
    card = page.get_by_role("dialog").last
    card.get_by_label("ФИО", exact=True).fill("Сотрудник Запада")
    employer = card.locator(".q-select").filter(has_text="Работодатель")
    for name in ("Восток", "Запад"):
        card.get_by_label("Организация журнала", exact=True).click()
        page.get_by_role("option", name="Журнал " + name, exact=True).click()
        expect(employer).not_to_contain_text("Восток")
        employer.click()
        expect(page.get_by_role("option")).to_have_count(1)
        page.get_by_role("option", name=name, exact=True).click()
        expect(employer).to_contain_text(name)
    save = card.get_by_role("button", name="Сохранить", exact=True)
    save.click()
    expect(page.get_by_text("Укажите дату приёма в организацию", exact=True)).to_be_visible()
    card.get_by_label("Дата приёма", exact=True).fill("2026-03-15")
    save.click()
    expect(card.get_by_label("ФИО", exact=True)).to_be_hidden()
    people = journal.users(token, organization_id="desk-west", organization="Запад", work_date="2026-03-15")
    assert list(people.values()) == ["Сотрудник Запада (без входа)"]


def test_inline_offline_employee_equipment_work_and_timesheet(office, pages):
    from playwright.sync_api import expect
    _, url, auth, password = office
    page, _ = pages
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form = page.get_by_role("dialog").first
    form.get_by_label("Номер путевого листа",exact=True).fill("INLINE-19")
    form.get_by_role("button", name="Добавить сотрудника",exact=True).click()
    child = page.get_by_role("dialog").last
    child.get_by_label("ФИО",exact=True).fill("Тестовый машинист")
    child.get_by_label("Дата приёма",exact=True).fill("2025-01-15")
    child.get_by_label("Категории сотрудника",exact=True).click()
    page.get_by_role("option",name="Погрузчики",exact=True).click()
    page.keyboard.press("Escape")
    child.get_by_text("Удостоверение тракториста-машиниста",exact=True).click()
    child.get_by_label("Серия УТМ", exact=True).fill("АБ 01")
    child.get_by_label("Номер УТМ", exact=True).fill("000123")
    child.get_by_label("Открытые категории: Удостоверение тракториста-машиниста",exact=True).click()
    page.get_by_role("option",name="C",exact=True).click()
    page.keyboard.press("Escape")
    child.get_by_label("Дата выдачи",exact=True).locator("visible=true").fill("2020-01-01")
    child.get_by_label("Действительно до",exact=True).locator("visible=true").fill("2090-01-01")
    assert not child.get_by_label("Логин",exact=True).is_visible()
    child.get_by_role("button",name="Сохранить",exact=True).click()
    expect(form.get_by_label("Фактически отработал",exact=True)).to_have_value("Тестовый машинист (без входа)")
    expect(form.get_by_role("button", name="Добавить сотрудника", exact=True)).to_be_hidden()
    form.get_by_role("button", name="Открыть карточку: Фактически отработал").click()
    expect(child.get_by_label("ФИО",exact=True)).to_have_value("Тестовый машинист")
    child.get_by_role("button", name="Отмена", exact=True).click()
    for action, name, field in [("Добавить технику","Погрузчик","Фактическая техника / госномер"),("Добавить объект","Карьер 19","Объект"),
                                ("Добавить контрагента","Партнёр 19","Контрагент")]:
        form.get_by_role("button",name=action,exact=True).click()
        child.get_by_label("Название",exact=True).fill(name)
        if action == "Добавить технику":
            child.get_by_label("Госномер",exact=True).fill("А123ВС")
            empty = child.locator(".q-field").filter(has_text="Бортовой номер").first
            expect(empty).to_have_class(re.compile(r"\bq-field--float\b"))
            name_field = child.locator(".q-field").filter(has_text="Название").first
            label = name_field.locator(".q-field__label")
            value = name_field.locator(".q-field__native")
            expect(label).to_have_css("font-weight", "400")
            expect(value).to_have_css("font-weight", "600")
            assert label.evaluate("e => getComputedStyle(e).color") != value.evaluate("e => getComputedStyle(e).color")
            child.get_by_label("Бортовой номер",exact=True).fill("Б-019")
            for label,option in [("Категория техники","Погрузчики"),("Требуемое удостоверение","Удостоверение тракториста-машиниста"),
                                 ("Требуемая категория прав","C")]:
                child.get_by_label(label,exact=True).click()
                page.get_by_role("option",name=option,exact=True).click()
        child.get_by_role("button",name="Сохранить",exact=True).click()
        expect(form.get_by_label(field,exact=True)).to_have_value(name if action != "Добавить технику" else "Погрузчик · гос. А123ВС · борт Б-019")
        expect(form.get_by_role("button", name=action, exact=True)).to_be_hidden()
        form.get_by_role("button", name=f"Открыть карточку: {field}", exact=True).click()
        expect(child.get_by_label("Название",exact=True)).to_have_value(name)
        child.get_by_role("button", name="Отмена", exact=True).click()
    equipment = form.get_by_label("Фактическая техника / госномер",exact=True)
    form.get_by_role("button", name="Очистить: Фактическая техника / госномер").click()
    equipment.fill("Б-019")
    expect(form.get_by_role("button", name="Добавить технику", exact=True)).to_be_hidden()
    page.get_by_role("option",name="Погрузчик · гос. А123ВС · борт Б-019",exact=True).click()
    assert form.get_by_label("Номер путевого листа",exact=True).input_value() == "INLINE-19"
    form.get_by_text("Выполненные работы",exact=True).click()
    assert not form.get_by_role("button",name="Новый тариф",exact=True).count()
    assert not page.get_by_role("button",name="Расчёт за месяц",exact=True).count()
    form.get_by_label("Работа без ремонта и дежурства, ч",exact=True).fill("2")
    form.get_by_label("Ремонт, ч",exact=True).fill("8")
    form.get_by_label("Рейсы",exact=True).fill("7")
    expect(form.get_by_text("Работа: 2:00 · табель, зарплата, заказчик")).to_be_visible()
    expect(form.get_by_text("Ремонт: 8:00 · табель, зарплата")).to_be_visible()
    form.get_by_role("button",name="Сохранить",exact=True).click()
    form.wait_for(state="hidden")
    expect(page.get_by_role("row").filter(has_text="INLINE-19").get_by_role("cell", name="7", exact=True)).to_be_visible()
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    form.get_by_role("tab", name="Сотрудники").click()
    person = form.get_by_role("row").filter(has_text="Тестовый машинист")
    person.get_by_role("checkbox").click()
    form.get_by_role("button", name="Допуски", exact=True).click()
    child.get_by_text("Удостоверение тракториста-машиниста", exact=True).click()
    expect(child.get_by_label("Серия УТМ", exact=True)).to_have_value("АБ 01")
    number = child.get_by_label("Номер УТМ", exact=True)
    expect(number).to_have_value("000123")
    expect(child.get_by_label("Дата выдачи", exact=True).locator("visible=true")).to_have_value("2020-01-01")
    number.fill("000456")
    child.get_by_role("button", name="Сохранить", exact=True).click()
    expect(person.get_by_role("checkbox")).not_to_be_checked()
    person.get_by_role("checkbox").click()
    form.get_by_role("button", name="Изменить сотрудника", exact=True).click()
    child.get_by_text("Удостоверение тракториста-машиниста", exact=True).click()
    expect(number).to_have_value("000456")
    child.get_by_role("button", name="Отмена", exact=True).click()
    form.get_by_role("button", name="Закрыть", exact=True).click()
    page.get_by_role("button", name="Документы", exact=True).click()
    page.get_by_role("button",name="Табель",exact=True).click()
    entries = page.get_by_role("dialog").get_by_role("row").filter(has_text="Тестовый машинист")
    expect(entries).to_have_count(2)
    expect(entries.filter(has_text="Работа").get_by_role("cell", name="2", exact=True)).to_be_visible()
    expect(entries.filter(has_text="Ремонт").get_by_role("cell", name="8", exact=True)).to_be_visible()


def test_monthly_payroll_ui_bonus_and_cancellation(office,pages):
    _,url,auth,password = office
    page,_ = pages
    assert auth.admin_create_user(username="office-payroll-test",display_name="Проверка ведомости",
                                  password=password,roles=["user"],organization_id="north",must_change_password=False)
    auth.set_payroll_owner("office-payroll-test")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    driver = journal.save_employee(token, organization_id="north", offline=True, create=True,
                                   display_name="Проверка ремонта")
    journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                             shift_number=1, employee=driver, equipment="Т25", workplace="Объект",
                             hours=3, repair_hours=8, trip_count=4, waybill_number="TEST-15"))
    sign_in(page,url,"office-payroll-test",password)
    form = page.locator(".rag-payroll-view")
    form.wait_for()
    child = page.get_by_role("dialog").last
    assert not page.get_by_role("button",name="Новая смена",exact=True).count()
    form.get_by_label("Организация журнала",exact=True).click()
    page.get_by_role("option",name=ORG,exact=True).click()
    form.get_by_role("button", name="Настройки зарплаты", exact=True).click()
    page.get_by_role("button", name="ФИО для квитков", exact=True).click()
    child.get_by_label("Сотрудник или логин", exact=True).click()
    page.get_by_role("option", name="Проверка ведомости · office-payroll-test", exact=True).click()
    child.get_by_label("Фамилия Имя Отчество").fill("Тестов Пётр Иванович")
    child.get_by_role("button", name="Сохранить ФИО").click()
    child.wait_for(state="hidden")
    assert auth.get_user(username="office-payroll-test")["display_name"] == "Проверка ведомости"
    form.get_by_role("tab",name="Тарифы",exact=True).click()
    form.get_by_role("button",name="Новый тариф",exact=True).click()
    child.get_by_role("button", name="Ремонт", exact=True).click()
    child.get_by_label("Ставка, ₽ за единицу",exact=True).fill("250")
    child.get_by_role("button",name="Сохранить тариф",exact=True).click()
    form.get_by_role("cell",name="250.00",exact=True).wait_for()
    form.get_by_role("tab", name="Часы и рейсы").click()
    repair = form.get_by_role("row").filter(has_text="TEST-15").filter(
        has=page.get_by_role("cell", name="Ремонт", exact=True))
    repair.get_by_role("cell", name="2000.00", exact=True).wait_for()
    repair.get_by_role("cell", name="Ремонт", exact=True).dblclick()
    child.get_by_label("Ставка за час, ₽", exact=True).fill("300")
    child.get_by_role("button", name="Сохранить", exact=True).click()
    repair.get_by_role("cell", name="2400.00", exact=True).wait_for()
    repair.get_by_role("checkbox").click()
    form.get_by_role("button", name="Ставка смены").click()
    child.get_by_role("button", name="По тарифу", exact=True).click()
    child.get_by_role("button", name="Сохранить", exact=True).click()
    repair.get_by_role("cell", name="2000.00", exact=True).wait_for()
    for mode, price, total in (("За час", "315.75", "947.25"), ("За рейс", "405", "1620.00")):
        form.get_by_role("button", name="Настройки зарплаты", exact=True).click()
        page.get_by_role("button", name="Оклад и тарифы", exact=True).click()
        child.get_by_label("Сотрудник", exact=True).click()
        page.get_by_role("option", name="Проверка ремонта", exact=True).click()
        child.get_by_role("radio", name=mode, exact=True).click()
        rate = child.get_by_label(f"Ставка {mode.lower()}, ₽", exact=True)
        rate.fill(price)
        child.get_by_role("button", name="Сохранить", exact=True).click()
        form.get_by_role("cell", name=total, exact=True).wait_for()
        repair.get_by_role("cell", name="2000.00", exact=True).wait_for()
    form.get_by_role("tab",name="Предварительный расчёт",exact=True).click()
    form.get_by_role("button",name="Норма месяца").click()
    child.get_by_role("button",name="Подтвердить норму").click()
    form.get_by_text("Норма:",exact=False).wait_for()
    form.get_by_role("button", name="Настройки зарплаты", exact=True).click()
    page.get_by_role("button",name="Оклад и тарифы",exact=True).click()
    child.get_by_label("Сотрудник",exact=True).click()
    page.get_by_role("option",name="Тестов Пётр Иванович",exact=True).click()
    child.get_by_role("radio",name="Оклад",exact=True).click()
    child.get_by_label("Оклад, ₽",exact=True).fill("48000")
    child.get_by_role("button",name="Сохранить",exact=True).click()
    form.get_by_role("cell",name="48000.00",exact=True).wait_for()
    form.get_by_role("tab",name="Начисления и удержания").click()
    form.get_by_role("button",name="Добавить операцию",exact=True).click()
    child.get_by_label("Сотрудник",exact=True).click()
    page.get_by_role("option",name="Тестов Пётр Иванович",exact=True).click()
    child.get_by_label("Вид операции",exact=True).click()
    page.get_by_role("option",name="Премия · Начисление",exact=True).click()
    child.get_by_label("Сумма, ₽",exact=True).fill("3000")
    child.get_by_label("Основание / документ",exact=True).fill("Приказ 15")
    child.get_by_role("button",name="Сохранить",exact=True).click()
    form.get_by_role("button",name="Добавить операцию",exact=True).click()
    child.get_by_label("Сотрудник",exact=True).click()
    page.get_by_role("option",name="Тестов Пётр Иванович",exact=True).click()
    child.get_by_label("Вид операции",exact=True).click()
    page.get_by_role("option",name="Профсоюзный взнос · Добровольный взнос",exact=True).click()
    assert child.get_by_label("Ставка, %",exact=True).input_value()=="1"
    child.get_by_role("checkbox",name="Есть заявление сотрудника на взнос").click()
    child.get_by_label("Основание / документ",exact=True).fill("Заявление 3")
    child.get_by_role("button",name="Сохранить",exact=True).click()
    form.get_by_role("row").filter(has_text="Заявление 3").get_by_role("cell",name="30.00",exact=True).wait_for()
    item = form.get_by_role("row").filter(has_text="Приказ 15")
    item.get_by_role("checkbox").click()
    form.get_by_role("button",name="Отменить с месяца").click()
    page.get_by_role("dialog").filter(has_text="Отменить «Премия»").get_by_role("button",name="Отменить с месяца").click()
    item.get_by_text("Отменена",exact=True).wait_for()


def test_payroll_button_for_designated_admin_but_not_other_admin(office, pages):
    _, url, auth, password = office
    allowed_page, denied_page = pages
    admin = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    auth.set_payroll_admin(admin)
    sign_in(allowed_page, url, admin, password)
    allowed_page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    allowed_page.locator(".rag-payroll-view").get_by_role("tab", name="Тарифы", exact=True).wait_for()
    sign_in(denied_page, url, ADMIN, password)
    denied_page.get_by_role("button", name="Документы", exact=True).click()
    denied_page.get_by_role("button", name="Табель", exact=True).wait_for()
    assert not denied_page.locator('[data-rag-usage="navigation.payroll"]').count()
    denied_page.goto(url + "/payroll")
    denied_page.wait_for_url(lambda target: target.endswith(("/search", "/shifts")))
    assert not denied_page.locator(".rag-payroll-view").count()


def test_personal_payroll_access_for_dispatcher(office, pages):
    _, url, auth, password = office
    allowed_page, denied_page = pages
    for username in ("payroll-dispatch", "other-dispatch"):
        assert auth.admin_create_user(username=username, password=password, roles=["user", "dispatcher"],
                                      organization_id="north", must_change_password=False)
    auth.set_payroll_delegate("payroll-dispatch", organization_id="north", enabled=True)
    for page, username in [(allowed_page, "payroll-dispatch"), (denied_page, "other-dispatch")]:
        sign_in(page, url, username, password)
        page.get_by_role("button", name="Ещё", exact=True).wait_for()
    allowed_page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    allowed_page.locator(".rag-payroll-view").get_by_role("tab", name="Тарифы", exact=True).wait_for()
    assert not denied_page.locator('[data-rag-usage="navigation.payroll"]').count()
    denied_page.goto(url + "/payroll")
    denied_page.wait_for_url(lambda target: target.endswith(("/search", "/shifts")))
    assert not denied_page.locator(".rag-payroll-view").count()


def test_company_and_date_filter_only_the_assigned_employee_in_attendance(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    org = "periods"
    assert auth.create_employee_organization(admin_username=root, organization_id=org, name="Журнал периодов")["ok"]
    assert auth.admin_create_user(username="period-manager", password=password, roles=["dispatcher"],
                                  organization_id=org, must_change_password=False)
    token = auth.create_session(username="period-manager")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for name in ("Альфа", "Бета"):
        journal.save_reference(token, "organization", name, organization_id=org)
    for name in ("Рабочий первый", "Рабочий второй"):
        journal.save_employee(token, organization_id=org, offline=True, create=True, display_name=name)
    sign_in(page, url, "period-manager", password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form = page.get_by_role("dialog").first
    form.get_by_label("Вид записи", exact=True).click()
    page.get_by_role("option", name="Явка без техники").click()
    form.get_by_label("Ремонт, ч", exact=True).fill("8")
    form.get_by_label("Перегон, ч", exact=True).fill("2")
    expect(form.get_by_text("Ремонт: 8:00 · табель, зарплата", exact=False)).to_be_visible()
    expect(form.get_by_label("Рейсы", exact=True)).to_be_hidden()
    day = form.get_by_label("Дата", exact=True)
    day.fill("2026-03-15")
    employer = form.get_by_label("Организация в путевом листе", exact=True)
    employer.click()
    page.get_by_role("option", name="Альфа", exact=True).click()
    empty = form.get_by_text("На дату смены в организации нет доступных сотрудников для назначения.")
    expect(empty).to_be_hidden()
    form.get_by_role("button", name="Периоды работы").click()
    child = page.get_by_role("dialog").filter(has_text="Работодатель")
    child.get_by_label("Сотрудник", exact=True).click()
    page.get_by_role("option", name="Рабочий первый (без входа)").click()
    expect(child.locator(".q-select").filter(has_text="Работодатель")).to_contain_text("Альфа")
    child.get_by_label("Дата приёма", exact=True).fill("2026-03-01")
    child.get_by_label("Дата увольнения", exact=True).fill("2026-03-15")
    child.get_by_role("button", name="Сохранить период").click()
    actual = form.get_by_label("Фактически отработал", exact=True)
    expect(actual).to_have_value("Рабочий первый (без входа)")
    assigned = form.get_by_label("Назначенный сотрудник", exact=True)
    form.get_by_text("Назначен другой сотрудник", exact=True).click()
    assigned.click()
    expect(page.get_by_role("option", name="Рабочий второй (без входа)")).to_have_count(0)
    page.get_by_role("option", name="Рабочий первый (без входа)").click()
    day.fill("2026-03-16")
    expect(empty).to_be_visible()
    expect(actual).to_have_value("Рабочий первый (без входа)")
    expect(assigned).to_have_value("")
    day.fill("2026-03-01")
    expect(empty).to_be_hidden()
    form.get_by_role("button", name="Очистить: Организация в путевом листе").click()
    employer.click()
    page.get_by_role("option", name="Бета", exact=True).click()
    expect(empty).to_be_visible()
    expect(actual).to_have_value("Рабочий первый (без входа)")
    form.get_by_role("button", name="Очистить: Фактически отработал").click()
    form.get_by_role("button", name="Добавить сотрудника", exact=True).click()
    card = page.get_by_role("dialog").filter(has_text="Создать учётную запись для входа")
    card.get_by_label("ФИО", exact=True).fill("Новый сотрудник Беты")
    expect(card.locator(".q-select").filter(has_text="Работодатель")).to_contain_text("Бета")
    card.get_by_label("Дата приёма", exact=True).fill("2026-03-01")
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(actual).to_have_value("Новый сотрудник Беты (без входа)")
    expect(child).to_have_count(0)
    form.get_by_role("button", name="Отмена", exact=True).click()
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    form.get_by_role("tab", name="Сотрудники").click()
    row = form.get_by_role("row").filter(has_text="Новый сотрудник Беты")
    expect(row).to_contain_text("Бета: с 01.03.2026")
    row.get_by_role("checkbox").click()
    form.get_by_role("button", name="Периоды работы", exact=True).click()
    child.get_by_role("row").filter(has_text="Бета").get_by_role("checkbox").click()
    child.get_by_role("button", name="Изменить период").click()
    child.get_by_label("Дата увольнения", exact=True).fill("2026-03-16")
    child.get_by_role("button", name="Сохранить период").click()
    expect(row).to_contain_text("Бета: 01.03.2026 – 16.03.2026")


def test_dispatcher_can_record_unlicensed_worker_without_changing_customer(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    org = "actual"
    assert auth.create_employee_organization(admin_username=root, organization_id=org, name="Журнал факта")["ok"]
    assert auth.admin_create_user(username="fact-dispatch", password=password, roles=["dispatcher"],
                                  organization_id=org, must_change_password=False)
    token = auth.create_session(username="fact-dispatch")
    j = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    j.save_reference(token, "organization", "База", organization_id=org)
    employer = j.references(token)[0]["id"]
    j.save_reference(token, "equipment", "Бульдозер 147", organization_id=org,
                     equipment_category="dozer", licence_kind="tractor", licence_mark="E")
    worker = j.save_employee(token, organization_id=org, offline=True, create=True, display_name="Исполнитель без допуска")
    j.save_employee(token, organization_id=org, offline=True, create=True, display_name="Истекли права",
                    categories=["dozer"], employer_id=employer, hire_date="2000-01-01",
                    licences={"tractor": dict(marks=["E"], since="2001-01-01", until="2010-01-01")})
    customer = j.save_employee(token, organization_id=org, offline=True, create=True, display_name="Штатный водитель",
                               categories=["dozer"], employer_id=employer, hire_date="2000-01-01",
                               licences={"tractor": dict(marks=["E"], since="2001-01-01", until="2090-01-01")})
    row = j.save(token, dict(organization_id=org, organization="База", work_date=date.today().isoformat(),
                             shift_number=1, workplace="Разрез", equipment="Бульдозер 147", employee=customer, hours=8))
    sign_in(page, url, "fact-dispatch", password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form = page.get_by_role("dialog").first
    form.get_by_text("Для заказчика другой водитель", exact=True).click()
    form.get_by_label("Отражён для заказчика", exact=True).click()
    expect(page.get_by_role("option", name="Штатный водитель (без входа)")).to_be_visible()
    expect(page.get_by_role("option", name="Истекли права (без входа)")).to_have_count(0)
    page.keyboard.press("Escape")
    form.get_by_role("button", name="Отмена", exact=True).click()
    page.get_by_role("row").filter(has_text="Бульдозер 147").get_by_role("checkbox").click()
    page.get_by_role("button", name="Изменить смену", exact=True).click()
    form.get_by_text("Для заказчика другой водитель", exact=True).click()
    form.get_by_label("Категория для заказчика", exact=True).click()
    page.get_by_role("option", name="Бульдозеры", exact=True).click()
    assigned = form.get_by_label("Отражён для заказчика", exact=True)
    assigned.click()
    driver = page.get_by_role("option", name="Штатный водитель (без входа)", exact=True)
    expect(driver).to_be_visible()
    option = page.get_by_role("option", name="Исполнитель без допуска (без входа)", exact=True)
    expect(option).to_have_count(0)
    driver.click()
    form.get_by_role("button", name="Очистить: Фактически отработал").click()
    actual = form.get_by_label("Фактически отработал", exact=True)
    actual.fill("Испол")
    option.click()
    expect(assigned).to_have_value("Штатный водитель (без входа)")
    expect(form.get_by_label("Фактическая техника / госномер", exact=True)).to_have_value("Бульдозер 147")
    form.get_by_role("button", name="Сохранить", exact=True).click()
    form.wait_for(state="hidden")
    saved = j.get(token, row["id"])
    assert (saved["employee"], saved["assigned_employee"], saved["status"]) == (worker, customer, "draft")


def test_dispatcher_checks_missing_driver_and_repairs_cards_in_place(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    org = "permits"
    assert auth.create_employee_organization(admin_username=root, organization_id=org, name="Журнал допуска")["ok"]
    assert auth.admin_create_user(username="permit-manager", password=password, roles=["dispatcher"],
                                  organization_id=org, must_change_password=False)
    token = auth.create_session(username="permit-manager")
    j = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    today = date.today().isoformat()
    j.save_reference(token, "organization", "База", organization_id=org)
    j.save_reference(token, "equipment", "Бульдозер", organization_id=org, equipment_category="dozer")
    j.save_reference(token, "equipment", "Трактор", organization_id=org, equipment_category="dozer",
                     licence_kind="tractor", licence_mark="E")
    employer = next(r["id"] for r in j.references(token) if r["name"] == "База")
    person = j.save_employee(token, organization_id=org, offline=True, create=True, display_name="Сменщик Иван",
                             categories=["dozer"], employer_id=employer, hire_date="2000-01-01")
    customer = j.save_employee(token, organization_id=org, offline=True, create=True, display_name="Водитель Пётр",
                               categories=["dozer"], employer_id=employer, hire_date="2000-01-01",
                               licences={"tractor": dict(marks=["E"], since="2001-01-01", until="2090-01-01")})
    saved = j.save(token, dict(organization_id=org, organization="База", work_date=today, shift_number=2,
                               workplace="Разрез", equipment="Бульдозер", employee=person, hours=11))
    j.set_categories(token, org, person, ["dozer"], licences={
        "tractor": dict(marks=["E"], since="2001-01-01", until="2010-01-01")})
    sign_in(page, url, "permit-manager", password)
    form = page.get_by_role("dialog").first
    page.get_by_role("row").filter(has_text="Бульдозер").get_by_role("checkbox").click()
    page.get_by_role("button", name="Изменить смену", exact=True).click()
    actual = form.get_by_label("Фактически отработал", exact=True)
    assigned = form.get_by_label("Отражён для заказчика", exact=True)
    expect(actual).to_have_value("Сменщик Иван (без входа)")
    customer_machine = form.get_by_label("Техника для заказчика", exact=True)
    expect(assigned).to_be_hidden()
    expect(customer_machine).to_be_hidden()
    form.get_by_label("Номер путевого листа", exact=True).fill("613")
    form.get_by_text("Для заказчика другой водитель", exact=True).click()
    assigned.fill("Сменщ")
    popup = page.locator(".q-menu:visible")
    popup.get_by_role("button", name="Проверить допуск").click()
    review = page.get_by_role("dialog").filter(has_text="Проверка допуска").last
    expect(review.get_by_text("УТМ в карточке до 01.01.2010.")).to_be_visible()
    expect(review.get_by_text("Не заполнено: вид удостоверения, категория прав.")).to_be_visible()
    review.get_by_role("button", name="Карточка техники").click()
    card = page.get_by_role("dialog").last
    for label, choice in (("Требуемое удостоверение", "Удостоверение тракториста-машиниста"),
                          ("Требуемая категория прав", "E")):
        card.get_by_label(label, exact=True).click()
        page.get_by_role("option", name=choice, exact=True).click()
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(review.get_by_text("На дату смены нет допуска:", exact=False)).to_be_visible()
    review.get_by_role("button", name="Карточка сотрудника").click()
    card.get_by_text("Удостоверение тракториста-машиниста", exact=True).click()
    card.get_by_label("Действительно до", exact=True).last.fill("2090-01-01")
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(review.get_by_text("По выбранным условиям ограничений нет.")).to_be_visible()
    page.keyboard.press("Escape")
    expect(form.get_by_label("Номер путевого листа", exact=True)).to_have_value("613")
    assigned.click()
    page.get_by_role("option", name="Сменщик Иван (без входа)").click()
    form.get_by_role("button", name="Очистить: Отражён для заказчика").click()
    expect(customer_machine).to_be_hidden()
    assigned.click()
    page.get_by_role("option", name="Водитель Пётр (без входа)").click()
    form.get_by_text("Для заказчика другая техника", exact=True).click()
    customer_machine.click()
    page.get_by_role("option", name="Трактор", exact=True).click()
    expect(actual).to_have_value("Сменщик Иван (без входа)")
    expect(assigned).to_have_value("Водитель Пётр (без входа)")
    form.get_by_role("button", name="Сохранить", exact=True).click()
    form.wait_for(state="hidden")
    row = j.get(token, saved["id"])
    assert (row["employee"], row["assigned_employee"], row["waybill_number"], row["work_minutes"]) == (person, customer, "613", 660)
    assert (row["equipment"], row["assigned_equipment"]) == ("Бульдозер", "Трактор")
    selection = page.get_by_role("row").filter(has_text="Бульдозер").get_by_role("checkbox")
    if not selection.is_checked():
        selection.click()
    page.get_by_role("button", name="Изменить смену", exact=True).click()
    expect(assigned).to_have_value("Водитель Пётр (без входа)")
    expect(customer_machine).to_have_value("Трактор")
    form.get_by_text("Для заказчика другая техника", exact=True).click()
    expect(customer_machine).to_be_hidden()
    expect(assigned).to_have_value("Водитель Пётр (без входа)")
    form.get_by_role("button", name="Сохранить", exact=True).click()
    form.wait_for(state="hidden")
    assert j.get(token, saved["id"])["assigned_equipment"] == ""


def test_directory_shortcut_double_click_and_equipment_batch(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    j = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for plate in ("К91", "К92", "К93"):
        j.save_reference(token, "equipment", "Машина группы", organization_id="north",
                         registration_number=plate, **TRUCK)
    j.save_employee(token, organization_id="north", create=True, offline=True, display_name="Сотрудник группы")
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_label("Название или номер").fill("Машина группы")
    rows = desk.get_by_role("row").filter(has_text="Машина группы")
    expect(rows).to_have_count(3)
    rows.first.get_by_text("Машина группы", exact=False).dblclick()
    card = page.get_by_role("dialog").last
    expect(card.get_by_label("Госномер", exact=True)).to_have_value("К91")
    card.get_by_role("button", name="Отмена", exact=True).click()
    # Double-click already selected the first row. Cancelling leaves it selected.
    expect(rows.first.get_by_role("checkbox")).to_be_checked()
    rows.nth(1).get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить выбранные (2)").click()
    apply = card.get_by_role("button", name="Применить к выбранным")
    expect(apply).to_be_disabled()
    card.get_by_role("checkbox").last.click()
    card.get_by_label("Категория прав", exact=True).click()
    page.get_by_role("option", name="D", exact=True).click()
    apply.click()
    expect(rows.filter(has_text="ВУ D")).to_have_count(2)
    expect(rows.filter(has_text="ВУ C")).to_have_count(1)
    desk.get_by_role("tab", name="Сотрудники").click()
    desk.get_by_label("Поиск по ФИО").fill("Сотрудник группы")
    desk.get_by_text("Сотрудник группы", exact=True).dblclick()
    expect(card.get_by_label("ФИО", exact=True)).to_have_value("Сотрудник группы")


def test_dispatcher_restores_archived_equipment_by_plate(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    assert auth.admin_create_user(username="fleet-dispatch", password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    token = auth.create_session(username="fleet-dispatch")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    machine = dict(organization_id="north", registration_number="5252 МВ 42", equipment_category="dozer",
                   licence_kind="tractor", licence_mark="E")
    name = journal.save_reference(token, "equipment", "Тест Т-25", **machine)
    ref = next(r for r in journal.references(token) if r["name"] == name)
    journal.save_reference(token, "equipment", "Тест Т-25", record_id=ref["id"], revision=ref["revision"],
                           archived=True, **machine)
    sign_in(page, url, "fleet-dispatch", password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_label("Название или номер").fill("5252")
    row = desk.get_by_role("row").filter(has_text=name)
    expect(row).to_contain_text("Архив")
    row.get_by_text(name, exact=True).dblclick()
    card = page.get_by_role("dialog").last
    archived = card.get_by_role("checkbox", name="В архиве")
    expect(archived).to_be_checked()
    archived.click()
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("Активна")
    restored, = [r for r in journal.references(token) if r["name"] == name]
    assert restored["id"] == ref["id"] and all(restored[k] == v for k, v in machine.items())


def test_copy_shift_prefills_number_and_date_and_keeps_original(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    j = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    j.save_reference(token, "equipment", "Машина копирования", organization_id="north", **TRUCK)
    person = j.save_employee(token, organization_id="north", offline=True, create=True,
                             display_name="Исполнитель копии")
    driver = j.save_employee(token, organization_id="north", offline=True, create=True, display_name="Водитель копии",
                             categories=["truck"], licences=TRUCK_DOC)
    day = date.today().isoformat()
    row = j.save(token, dict(organization_id="north", organization=ORG, work_date=day, employee=person,
                  assigned_employee=driver, equipment="Машина копирования", workplace="Двор", partner="Заказчик копии",
                  shift_number=1, waybill_number="00451", hours=3.5, repair_hours=2, breaks=0.25, comment="Примечание",
                  time_from="08:00", time_to="14:00"))
    original = j.transition(token, row["id"], row["revision"], "approved")
    sign_in(page, url, ADMIN, password)
    page.get_by_role("row").filter(has_text="Машина копирования").get_by_role("checkbox").click()
    copy = page.get_by_role("button", name="Копировать смену", exact=True)
    page.get_by_role("button", name="Другие действия с выбранными сменами", exact=True).click()
    copy.click()
    form = page.get_by_role("dialog").first
    expect(form.get_by_text(f'Черновик · копия смены №{row["id"]}')).to_be_visible()
    expect(form.get_by_label("Дата", exact=True)).to_have_value(day)
    number = form.get_by_label("Номер путевого листа", exact=True)
    expect(number).to_have_value("00451")
    expect(form.get_by_label("Фактически отработал", exact=True)).to_have_value("Исполнитель копии (без входа)")
    expect(form.get_by_label("Отражён для заказчика", exact=True)).to_have_value("Водитель копии (без входа)")
    save = form.get_by_role("button", name="Сохранить", exact=True)
    expect(save).to_be_disabled()
    expect(form.get_by_text("Измените номер или дату.", exact=False)).to_be_visible()
    form.get_by_role("button", name="Отмена", exact=True).click()
    assert j.list(token, date_from=day, date_to=day, employee=person)["count"] == 1
    page.get_by_role("button", name="Другие действия с выбранными сменами", exact=True).click()
    copy.click()
    number.fill("00452")
    expect(save).to_be_enabled()
    expect(form.get_by_text("Пересечение смен:", exact=False)).to_be_visible()
    form.get_by_label("Номер смены", exact=True).click()
    page.get_by_role("option", name="2", exact=True).click()
    form.get_by_label("Начало смены", exact=True).fill("14:00")
    form.get_by_label("Окончание смены", exact=True).fill("20:00")
    number.fill("00451")
    expect(save).to_be_disabled()
    number.fill("00452")
    save.click()
    form.wait_for(state="hidden", timeout=7000)
    rows = j.list(token, date_from=day, date_to=day, employee=person)["rows"]
    new, = [r for r in rows if r["id"] != original["id"]]
    assert (new["status"], new["waybill_number"], new["shift_number"]) == ("draft", "00452", 2)
    assert j.get(token, original["id"]) == original
    for key in ("employee", "assigned_employee", "equipment", "partner", "workplace", "comment",
                "work_minutes", "repair_minutes", "break_minutes"):
        assert new[key] == original[key]


def test_rental_editor_and_reopening_the_shift_with_an_empty_roster(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    org = "rental"
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    assert auth.create_employee_organization(admin_username=root, organization_id=org, name="Аренда")["ok"]
    assert auth.admin_create_user(username="rent-dispatch", password=password, roles=["dispatcher"],
                                  organization_id=org, must_change_password=False)
    t = auth.create_session(username="rent-dispatch")
    j = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    j.save_reference(t, "organization", "Арендатор", organization_id=org)
    j.save_reference(t, "equipment", "Бульдозер 25", organization_id=org,
                     equipment_category="dozer", licence_kind="tractor", licence_mark="E")
    person = j.save_employee(t, organization_id=org, offline=True, create=True, display_name="Исполнитель аренды",
                             categories=["dozer"], licences={"tractor": dict(marks=["E"], since="2001-01-01", until="2090-01-01")})
    actual = j.save_employee(t, organization_id=org, offline=True, create=True, display_name="Работник")
    sign_in(page, url, "rent-dispatch", password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_label("Название или номер").fill("Бульдозер 25")
    desk.get_by_text("Бульдозер 25", exact=True).dblclick()
    card = page.get_by_role("dialog").last
    card.get_by_role("button", name="Аренда с экипажем").click()
    card.get_by_label("Организация в путевом листе", exact=True).click()
    page.get_by_role("option", name="Арендатор", exact=True).click()
    card.get_by_label("Исполнитель по аренде", exact=True).click()
    page.get_by_role("option", name="Исполнитель аренды (без входа)").click()
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(desk.get_by_label("Название или номер")).to_be_visible()
    expect(page.get_by_role("dialog")).to_have_count(1)
    page.keyboard.press("Escape")
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form = page.get_by_role("dialog").first
    for key, name in (("Фактическая техника / госномер", "Бульдозер 25"),
                      ("Фактически отработал", "Работник (без входа)")):
        form.get_by_label(key, exact=True).click()
        page.get_by_role("option", name=name, exact=True).click()
    form.get_by_text("Для заказчика другой водитель", exact=True).click()
    assigned = form.get_by_label("Отражён для заказчика", exact=True)
    assigned.fill("Испол")
    page.get_by_role("option", name="Исполнитель аренды · аренда с экипажем").click()
    expect(form.get_by_text("не подтверждён допуск", exact=False)).to_be_visible()
    form.get_by_role("button", name="Отмена", exact=True).click()
    row = j.save(t, dict(organization_id=org, organization="Арендатор", work_date=date.today().isoformat(),
                         shift_number=1, workplace="Разрез", equipment="Бульдозер 25", employee=actual,
                         assigned_employee=person, hours=11))
    page.reload()
    page.get_by_role("row").filter(has_text="Бульдозер 25").get_by_role("checkbox").click()
    page.get_by_role("button", name="Изменить смену", exact=True).click()
    expect(assigned).to_have_value("Исполнитель аренды · аренда с экипажем")
    form.get_by_role("button", name="Сохранить", exact=True).click()
    form.wait_for(state="hidden")
    saved = j.get(t, row["id"])
    assert saved["employee"] == actual and saved["assigned_employee"] == person and saved["crew_rental_id"]


def test_machine_filters_customer_driver_only_in_either_selection_order(office,pages):
    _,url,auth,password=office
    page,_=pages
    j=WorkShiftJournal(Path(auth.db_path).parent/"work_shifts.db",auth)
    t=auth.create_session(username=ADMIN)
    for name,category,kind,mark in [("Грейдер Г-78","grader","tractor","C"),("Легковой Б-78","car","road","B")]:
        j.save_reference(t,"equipment",name,organization_id="north",equipment_category=category,licence_kind=kind,licence_mark=mark)
        j.save_employee(t,organization_id="north",create=True,offline=True,display_name="Оператор "+name,
                        categories=[category],licences={kind:dict(marks=[mark],since="2020-01-01",until="2090-01-01")})
    sign_in(page,url,ADMIN,password)
    def open_form():
        page.get_by_role("button",name="Новая смена",exact=True).click()
        return page.get_by_role("dialog")
    form=open_form()
    form.get_by_label("Фактическая техника / госномер",exact=True).click()
    page.get_by_role("option",name="Грейдер Г-78",exact=True).click()
    form.get_by_label("Фактически отработал",exact=True).click()
    page.get_by_role("option",name="Оператор Грейдер Г-78 (без входа)",exact=True).wait_for()
    page.get_by_role("option",name="Оператор Легковой Б-78 (без входа)",exact=True).click()
    form.get_by_text("Для заказчика другой водитель", exact=True).click()
    form.get_by_label("Отражён для заказчика", exact=True).click()
    page.get_by_role("option",name="Оператор Грейдер Г-78 (без входа)",exact=True).wait_for()
    assert not page.get_by_role("option",name="Оператор Легковой Б-78 (без входа)",exact=True).is_visible()
    page.keyboard.press("Escape")
    form.get_by_role("button",name="Отмена",exact=True).click()
    form=open_form()
    form.get_by_label("Фактически отработал",exact=True).click()
    page.get_by_role("option",name="Оператор Легковой Б-78 (без входа)",exact=True).click()
    form.get_by_label("Фактическая техника / госномер",exact=True).click()
    page.get_by_role("option",name="Легковой Б-78",exact=True).wait_for()
    page.get_by_role("option",name="Грейдер Г-78",exact=True).click()
    form.get_by_text("Для заказчика другой водитель", exact=True).click()
    form.get_by_label("Отражён для заказчика", exact=True).click()
    page.get_by_role("option",name="Оператор Грейдер Г-78 (без входа)",exact=True).click()
    assert form.get_by_label("Фактически отработал",exact=True).input_value()=="Оператор Легковой Б-78 (без входа)"


def test_freight_note_editor_keeps_kg_and_derives_trips(office, pages):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_text("Транспортные накладные", exact=True).click()
    add = dialog.get_by_role("button", name="Добавить ТН", exact=True)
    add.click()
    expect(dialog.get_by_label("Рейсы", exact=True)).to_be_enabled()
    dialog.get_by_label("№ ТН", exact=True).fill("584")
    dialog.get_by_label("Груз, кг", exact=True).fill("35150")
    add.click()
    expect(dialog.get_by_label("Рейсы", exact=True)).to_have_value("1")
    dialog.get_by_label("№ ТН", exact=True).last.fill("585")
    expect(dialog.get_by_label("Рейсы", exact=True)).to_have_value("2")
    dialog.get_by_role("button", name="Убрать ТН").last.click()
    expect(dialog.get_by_label("Рейсы", exact=True)).to_have_value("1")
    expect(dialog.get_by_label("Груз, кг", exact=True)).to_have_value("35150")


def test_journal_sort_group_and_approve_many(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    keys = [journal.save_employee(token, organization_id="north", create=True, offline=True, display_name=name)
            for name in ("Яшин Иван", "Абрамов Пётр")]
    for i, (driver, place) in enumerate([(0, "Участок 2"), (1, "Участок 2"), (1, "Участок 10")]):
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                     shift_number=1, employee=keys[driver], equipment=f"Тест-{i}", workplace=place,
                     hours=i + 1, repair_hours=1, waybill_number=f"BULK-{i}"))
    sign_in(page, url, ADMIN, password)
    rows = page.get_by_role("row").filter(has_text="BULK-")
    expect(rows).to_have_count(3)
    page.set_viewport_size({"width": 1562, "height": 900})
    headers = page.locator(".rag-shift-journal .rag-shift-heading")
    expect(headers).to_have_count(18)
    expect(headers.filter(has_text="Группа водителей")).to_have_count(1)
    page.evaluate("document.fonts.ready")

    def header_geometry():
        return headers.evaluate_all("""headings => headings.map(heading => {
            const label = heading.querySelector('.rag-shift-filter').getBoundingClientRect();
            const arrow = heading.querySelector('.rag-shift-sort').getBoundingClientRect();
            return [heading.offsetWidth, Math.round(arrow.left - label.right),
                    Math.round(label.y + label.height / 2 - arrow.y - arrow.height / 2)];
        })""")

    geometry = header_geometry()
    page.screenshot(path=str(tmp_path / 'journal.png'))
    assert all(gap >= 0 and abs(delta) <= 1 for _, gap, delta in geometry), geometry
    for key in ("Объект", "Сотрудник"):
        page.get_by_role("button", name="Сортировать: " + key, exact=True).click()
        expect(page.get_by_role("button", name="Убрать сортировку: " + key, exact=True)).to_be_visible()
    expect(rows).to_have_text([re.compile(f"BULK-{i}") for i in (1, 0, 2)])
    assert header_geometry() == geometry
    page.get_by_role("button", name="Сортировать: Сотрудник", exact=True).click()
    expect(rows.first).to_contain_text("BULK-0")
    page.get_by_role("button", name="Фильтр: Объект", exact=True).click()
    page.locator(".rag-column-filter").get_by_label("Объект", exact=True).fill("Участок 2")
    page.get_by_role("option", name="Участок 2", exact=True).click()
    expect(rows).to_have_count(2)
    page.get_by_role("button", name="Сводка", exact=True).click()
    expect(page.get_by_role("row").filter(has_text="Участок 2")).to_have_count(4)
    page.get_by_role("button", name="Закрыть сводку").click()
    for i in (0, 1):
        rows.nth(i).get_by_role("checkbox").click()
    expect(page.get_by_text("Выбрано: 2 · Работа: 3 ч · Ремонт: 2 ч", exact=True)).to_be_visible()
    expect(page.get_by_role("button", name="Изменить выбранные", exact=True)).to_be_enabled()
    page.get_by_role("button", name="Другие действия с выбранными сменами", exact=True).click()
    expect(page.get_by_role("button", name="Удалить выбранные", exact=True)).to_be_enabled()
    page.keyboard.press("Escape")
    expect(page.get_by_role("button", name="Оформить путевой лист", exact=True)).to_be_hidden()
    page.get_by_role("button", name="Подтвердить", exact=True).click()
    dialog = page.get_by_role("dialog")
    expect(dialog).to_contain_text("Подтвердить выбранные смены? (2)")
    dialog.get_by_role("button", name="Подтвердить", exact=True).click()
    expect(rows.filter(has_text="Подтверждено")).to_have_count(2)
    rows.first.get_by_role("checkbox").click()
    expect(page.get_by_text(re.compile("^Выбрано: 1 ·"))).to_be_visible()
    page.reload()
    expect(rows).to_have_count(2)
    expect(rows.first).to_contain_text("BULK-0")
    expect(rows.first.get_by_role("checkbox")).not_to_be_checked()
    for key in ("Объект", "Сотрудник"):
        expect(page.get_by_role("button", name="Убрать сортировку: " + key, exact=True)).to_be_visible()
    page.get_by_role("button", name="Сбросить сортировку", exact=True).click()
    expect(page.get_by_role("button", name="Сбросить сортировку", exact=True)).to_be_hidden()
    page.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    expect(rows).to_have_count(3)
    page.reload()
    expect(rows).to_have_count(3)
    expect(page.get_by_role("button", name="Сбросить сортировку", exact=True)).to_be_hidden()


def test_drag_sort_levels_preview_cancel_direction_and_persistence(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    user = "sort-dispatcher"
    assert auth.admin_create_user(username=user, password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    token = auth.create_session(username=user)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for i, site in enumerate(("База", "ЦТК", "База")):
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                     employee=user, shift_number=1, equipment=f"Машина {i}", workplace=site,
                     hours=i + 1, waybill_number=f"SORT-{i}"))
    sign_in(page, url, user, password)
    rows = page.locator(".rag-shift-journal tbody tr").filter(has_text="SORT-")
    chips = page.locator(".rag-sort-chip[data-sort-field]")
    for label in ("Объект", "Дата", "Работа, ч"):
        page.get_by_role("button", name="Сортировать: " + label, exact=True).click()
        expect(page.get_by_role("button", name="Убрать сортировку: " + label, exact=True)).to_be_visible()
    chips.last.locator("button").first.click()
    expect(rows).to_have_text([re.compile(f"SORT-{i}") for i in (2, 0, 1)])
    def center(item):
        box = item.bounding_box()
        return (box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)

    def settled():
        chips.evaluate_all("nodes => Promise.all(nodes.flatMap(n => n.getAnimations().map(a => a.finished)))")

    def drag_to_first():
        settled()
        start, end = center(chips.last.locator("button").first), center(chips.first)
        page.mouse.move(*start)
        page.mouse.down()
        page.mouse.move(*end, steps=12)
        expect(page.locator(".rag-sort-chip.dragging")).to_contain_text("1. Работа, ч")
        expect(page.locator(".rag-sort-ghost")).to_be_visible()
        expect(chips.nth(1)).to_contain_text("3. Дата")
        settled()
        assert chips.last.bounding_box()["x"] < chips.first.bounding_box()["x"]
        expect(rows).to_have_text([re.compile(f"SORT-{i}") for i in (2, 0, 1)])

    drag_to_first()
    page.keyboard.press("Escape")
    page.mouse.up()
    expect(page.locator(".rag-sort-ghost")).to_have_count(0)
    expect(chips).to_contain_text(["1. Объект", "2. Дата", "3. Работа, ч"])
    drag_to_first()
    page.mouse.move(1, 1)
    page.mouse.up()
    expect(page.locator(".rag-sort-ghost")).to_have_count(0)
    expect(chips).to_contain_text(["1. Объект", "2. Дата", "3. Работа, ч"])
    page.locator(".rag-sort-levels").screenshot(path=str(tmp_path / "sort.png"))
    drag_to_first()
    page.locator(".rag-sort-levels").screenshot(path=str(tmp_path / "preview.png"))
    page.mouse.up()
    expect(chips).to_contain_text(["1. Работа, ч", "2. Объект", "3. Дата"])
    expect(rows).to_have_text([re.compile(f"SORT-{i}") for i in (2, 1, 0)])
    expect(page.get_by_role("button", name="Сортировать: Работа, ч", exact=True)).to_contain_text("1")
    page.reload()
    expect(chips).to_contain_text(["1. Работа, ч", "2. Объект", "3. Дата"])
    expect(rows).to_have_text([re.compile(f"SORT-{i}") for i in (2, 1, 0)])
    page.set_viewport_size({"width": 390, "height": 844})
    page.get_by_role("button", name="Полная таблица", exact=True).click()
    page.get_by_role("button", name="Сортировка · 3", exact=True).click()
    session = page.context.new_cdp_session(page)
    session.send("Emulation.setTouchEmulationEnabled", {"enabled": True})
    for kind, (x, y) in (("touchStart", center(chips.first)), ("touchMove", center(chips.last))):
        session.send("Input.dispatchTouchEvent", {"type": kind, "touchPoints": [dict(x=x, y=y)]})
    expect(page.locator(".rag-sort-chip.dragging")).to_contain_text("3. Работа, ч")
    session.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
    session.send("Emulation.setTouchEmulationEnabled", {"enabled": False})
    session.detach()
    expect(chips).to_contain_text(["1. Объект", "2. Дата", "3. Работа, ч"])
    expect(rows).to_have_text([re.compile(f"SORT-{i}") for i in (2, 0, 1)])
    chips.first.locator("button").first.press("Alt+ArrowRight")
    expect(chips).to_contain_text(["1. Дата", "2. Объект", "3. Работа, ч"])
    expect(chips.nth(1).locator("button").first).to_be_focused()
    chips.first.locator(".rag-sort-remove").click()
    expect(chips).to_contain_text(["1. Объект", "2. Работа, ч"])


def test_journal_calendar_periods_and_manual_dates(office, pages, tmp_path):
    from playwright.sync_api import expect

    from rag_catalog.ui.work_shifts_view import _JOURNAL_PERIODS, _journal_period

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    today = date.today()
    last_year = today.replace(year=today.year - 1, month=12, day=31)
    for day in (last_year, today):
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=day.isoformat(),
                                 shift_number=1, equipment="Тест периода", workplace="Стройка",
                                 hours=3, waybill_number=f"RANGE-{day}"))
    sign_in(page, url, ADMIN, password)
    rows = page.get_by_role("row").filter(has_text="RANGE-")
    expect(rows).to_have_count(1)
    expect(page.get_by_role("button", name="Фильтр: Объект", exact=True)).to_be_visible()
    expect(page.locator(".rag-column-filter:visible")).to_have_count(0)
    start = page.get_by_label("С", exact=True)
    end = page.get_by_label("По", exact=True)
    period = page.get_by_role("button", name="Период", exact=True)
    for unit, current, previous in _JOURNAL_PERIODS:
        for label in (current, previous):
            first, last = _journal_period(today, unit, previous=label == previous)
            period.click()
            page.get_by_role("button", name=label, exact=True).click()
            expect(start).to_have_value(first.isoformat())
            expect(end).to_have_value(last.isoformat())
            expect(rows).to_have_count(sum(first <= day <= last for day in (last_year, today)))
    expect(rows).to_contain_text(f"RANGE-{last_year}")
    end.fill(today.isoformat())
    page.get_by_role("button", name="Показать смены").click()
    expect(rows).to_have_count(2)
    page.reload()
    expect(rows).to_have_count(2)
    expect(start).to_have_value(first.isoformat())
    expect(end).to_have_value(today.isoformat())
    page.set_viewport_size({"width": 390, "height": 780})
    page.get_by_role("button", name="Полная таблица", exact=True).click()
    period.click()
    page.get_by_role("button", name="Сегодня", exact=True).click()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text(f"RANGE-{today}")
    assert auth.get_user_settings(username=ADMIN)["shifts"]["period"] == "day"
    page.screenshot(path=str(tmp_path / "period-mobile.png"))


def test_search_employee_in_journal_by_partial_name(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for i, name in enumerate(("Шумилов Андрей Петрович", "Шумилов Виктор Семёнович")):
        key = journal.save_employee(token, organization_id="north", create=True, offline=True, display_name=name)
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                                 shift_number=1, employee=key, equipment="Тест", workplace="Объект",
                                 hours=3, waybill_number=f"LOOKUP-{i}"))
    sign_in(page, url, ADMIN, password)
    rows = page.get_by_role("row").filter(has_text="LOOKUP-")
    expect(rows).to_have_count(2)
    employee = page.get_by_role("button", name="Фильтр: Сотрудник", exact=True)
    popup = page.locator(".rag-column-filter:visible")
    employee.click()
    search = popup.get_by_label("Сотрудник", exact=True)
    search.fill("шУмиЛ")
    options = page.get_by_role("option").filter(has_text="Шумилов")
    expect(options).to_have_count(2)
    expect(options.first).to_contain_text("Андрей")
    search.fill("викт")
    expect(options).to_have_count(1)
    options.first.click()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("LOOKUP-1")
    expect(popup).to_be_hidden()
    page.get_by_role("button", name="Фильтр: Статус", exact=True).click()
    page.get_by_role("option", name="Черновик", exact=True).click()
    caption = page.locator(".rag-conditions:visible").filter(has_text="Шумилов")
    expect(caption).to_contain_text("Черновик")
    page.reload()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("LOOKUP-1")
    expect(caption).to_contain_text("Черновик")
    expect(search).to_be_hidden()
    expect(page.locator(".rag-conditions:visible")).to_contain_text("Шумилов Виктор Семёнович")
    employee.click()
    search.fill("петров")
    page.get_by_role("option").filter(has_text="Шумилов Андрей").click()
    expect(rows).to_contain_text("LOOKUP-0")
    employee.click()
    search.fill("несуществующий")
    expect(page.get_by_text("Сотрудник не найден", exact=True)).to_be_visible()
    search.press("Escape")
    expect(search).to_be_hidden()
    expect(rows).to_contain_text("LOOKUP-0")
    employee.click()
    popup.get_by_role("button", name="Сбросить", exact=True).click()
    expect(rows).to_have_count(2)
    expect(page.locator(".rag-conditions:visible")).to_contain_text("Черновик")
    page.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    expect(page.locator(".rag-conditions:visible")).to_have_count(0)


def test_journal_page_survives_new_browser_session(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, other = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for i in range(51):
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                                 shift_number=1, equipment=f"Самосвал {i}", workplace="Площадка 51",
                                 hours=1, waybill_number=f"PAGE-{i}"))
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Фильтр: Объект", exact=True).click()
    page.locator(".rag-column-filter").get_by_label("Объект", exact=True).fill("Площадка 51")
    page.get_by_role("option", name="Площадка 51", exact=True).click()
    expect(page.get_by_text("1–50 из 51", exact=True)).to_be_visible()

    page.set_viewport_size({"width": 1562, "height": 780})
    checks = page.locator(".rag-shift-journal tbody").get_by_role("checkbox")
    bar = page.locator(".rag-shift-selection")
    expect(bar).to_be_hidden()
    checks.first.click()
    expect(checks.last).not_to_be_in_viewport()
    expect(bar).to_be_in_viewport(ratio=0.99)
    for action in bar.get_by_role("button").all():
        expect(action).to_be_in_viewport(ratio=0.99)

    checks.nth(1).click()
    batch = bar.get_by_role("button", name="Изменить выбранные", exact=True)
    expect(batch).to_be_enabled()
    checks.nth(24).evaluate("el => el.scrollIntoView({block: 'center'})")
    expect(checks.first).not_to_be_in_viewport()
    expect(batch).to_be_in_viewport(ratio=0.99)
    page.set_viewport_size({"width": 390, "height": 780})
    expect(bar).to_be_in_viewport(ratio=0.99)

    page.set_viewport_size({"width": 1562, "height": 780})
    following = page.get_by_role("button", name="Следующая страница", exact=True)
    following.evaluate("el => el.scrollIntoView({block: 'start'})")
    expect(bar).to_be_in_viewport(ratio=0.99)
    for control in (checks.last, following):
        expect(control).to_be_in_viewport(ratio=0.99)
        control.click(trial=True, timeout=5000)
    bar.get_by_role("button", name="Снять выделение", exact=True).click()
    expect(bar).to_be_hidden()

    following.click()
    expect(page.get_by_text("51–51 из 51", exact=True)).to_be_visible()
    sign_in(other, url, ADMIN, password)
    expect(other.get_by_text("51–51 из 51", exact=True)).to_be_visible()
    expect(other.locator(".rag-shift-journal tbody tr")).to_have_count(1)
    other.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    expect(other.get_by_text(re.compile("^1–50 из "))).to_be_visible()
