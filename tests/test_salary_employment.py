"""A payroll operator can record employment without obtaining dispatcher rights."""

from pathlib import Path

import pytest
from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_payroll_view import employment_columns


@pytest.fixture
def employer(payroll):
    journal, service, tokens = payroll
    journal.save_reference(tokens["dispatch"], "organization", "Завод")
    options = service.employment_options(tokens["cloud"], "default")
    return next(key for key, label in options["employers"].items() if label == "Завод")


def test_salary_periods_preserve_rehires_and_statement(payroll, employer):
    journal, service, tokens = payroll
    scope = tokens["cloud"], "default"
    first = dict(employer_id=employer, hired_on="2026-03-21", dismissed_on="2026-06-02")
    service.set_pay_method(*scope, "2026-03", "driver", "salary", "48000", revision=None, employment=first)
    sheet = service.sheet(*scope, "2026-06")
    driver = sheet["people"]["driver"]
    assert driver["salary"] == 4800000
    assert employment_columns(driver) == dict(employer="Завод", hired_on="21.03.2026", dismissed_on="02.06.2026")
    assert not service.sheet(*scope, "2026-02")["people"]
    assert not service.sheet(*scope, "2026-07")["people"]["driver"]["employment_periods"]

    second = dict(employer_id=employer, hired_on="2026-06-14")
    service.set_pay_method(*scope, "2026-06", "driver", "salary", "48000",
                           revision=driver["pay_revision"], employment=second)
    updated = service.sheet(*scope, "2026-06")
    assert updated["snapshot"] == sheet["snapshot"]
    assert [r["hired_on"] for r in updated["people"]["driver"]["employment_periods"]] == ["2026-06-14", "2026-03-21"]
    assert len(service.sheet(*scope, "2026-07")["people"]["driver"]["employment_periods"]) == 1
    assert len(journal.employment_periods(tokens["dispatch"], "default", "driver")) == 2
    with pytest.raises(PermissionError):
        journal.employment_periods(*scope, "driver")


def test_atomic_pay_method_and_employment_edits(payroll, employer):
    _, service, tokens = payroll
    scope = tokens["cloud"], "default"
    pay = *scope, "2026-05", "driver", "salary"
    start = dict(employer_id=employer, hired_on="2026-04-04")
    service.set_pay_method(*pay, "48000", employment=start)
    row = service.employment_options(*scope)["periods"]["driver"][0]
    correction = dict(start, period_id=row["id"], revision=row["revision"], hired_on="2026-04-01")
    with pytest.raises(ValueError, match="Способ оплаты"):
        service.set_pay_method(*pay, "50000", revision=None, employment=correction)
    assert service.employment_options(*scope)["periods"]["driver"] == [row]
    service.save_employment(*scope, "driver", correction)
    with pytest.raises(ValueError, match="Период работы изменён"):
        service.set_pay_method(*pay, "50000", employment=correction)
    with pytest.raises(ValueError, match="пересекаться"):
        service.set_pay_method(*pay, "51000", employment=start)
    assert service.sheet(*scope, "2026-05")["people"]["driver"]["salary"] == 4800000
    assert service.employment_options(*scope)["periods"]["driver"][0]["hired_on"] == "2026-04-01"


def test_employment_permissions_and_no_implicit_employer(payroll, employer):
    journal, service, tokens = payroll
    scope = tokens["cloud"], "default"
    offline = journal.save_employee(tokens["dispatch"], offline=True, create=True,
                                    display_name="Петров Тест", hire_date="2026-05-04")
    service.set_salary(*scope, "2026-05", offline, "45000")
    options = service.employment_options(*scope)
    assert options["hire_dates"][offline] == "2026-05-04"
    assert offline not in options["periods"]
    assert employment_columns(service.sheet(*scope, "2026-05")["people"][offline])["employer"] == "Не указан"
    period = dict(employer_id=employer, hired_on="2026-05-04")
    with pytest.raises(PermissionError):
        service.employment_options(tokens["dispatch"], "default")
    with pytest.raises(PermissionError):
        service.save_employment(tokens["driver"], "default", offline, period)
    with pytest.raises(ValueError):
        service.save_employment(*scope, "staff:unknown", dict(period, new_employee=True))
    with pytest.raises(ValueError):
        service.set_pay_method(*scope, "2026-05", offline, "hour", 300, employment=period)
    assert journal.auth.create_employee_organization(admin_username="admin", organization_id="south", name="Юг")["ok"]
    journal.save_reference(tokens["admin"], "organization", "Южный завод", organization_id="south")
    foreign = service.employment_options(tokens["cloud"], "south")
    foreign_id = next(key for key, label in foreign["employers"].items() if label == "Южный завод")
    assert foreign_id not in service.employment_options(*scope)["employers"]
    with pytest.raises(ValueError, match="из справочника"):
        service.save_employment(*scope, offline, dict(period, employer_id=foreign_id))
    service.save_employment(*scope, offline, period)
    assert service.employment_options(*scope)["periods"][offline][0]["employer"] == "Завод"


def test_salary_employment_from_payroll_view(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    assert auth.admin_create_user(username="salary-owner", password=password, roles=["user"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_owner("salary-owner")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    admin = auth.create_session(username=ADMIN)
    journal.save_reference(admin, "organization", "Завод", organization_id="north")
    employee = journal.save_employee(admin, organization_id="north", offline=True, create=True,
                                     display_name="Петров Тест", hire_date="2026-05-04")
    sign_in(page, url, "salary-owner", password)
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    view.get_by_label("Расчётный месяц", exact=True).fill("2026-05")
    view.get_by_role("button", name="Настройки зарплаты", exact=True).click()
    page.get_by_role("button", name="Оклад и тарифы", exact=True).click()
    dialog = page.get_by_role("dialog").last
    dialog.get_by_label("Сотрудник", exact=True).click()
    page.get_by_role("option", name="Петров Тест", exact=True).click()
    dialog.get_by_role("radio", name="Оклад", exact=True).click()
    dialog.get_by_label("Оклад, ₽", exact=True).fill("45000")
    dialog.get_by_label("Работодатель", exact=True).click()
    page.get_by_role("option", name="Завод", exact=True).click()
    dialog.get_by_role("button", name="Взять дату приёма из карточки").click()
    expect(dialog.get_by_label("Дата приёма", exact=True)).to_have_value("2026-05-04")
    dialog.get_by_role("button", name="Сохранить", exact=True).click()
    row = view.get_by_role("row").filter(has_text="Петров Тест")
    expect(row).to_contain_text("04.05.2026")
    expect(row).to_contain_text("Завод")
    row.get_by_role("checkbox").click()
    view.get_by_role("button", name="Трудоустройство", exact=True).click()
    dialog.get_by_label("Дата увольнения", exact=True).fill("2026-05-25")
    dialog.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("25.05.2026")
    assert journal.employment_periods(admin, "north", employee)[0]["dismissed_on"] == "2026-05-25"
    row.get_by_role("checkbox").click()
    view.get_by_role("button", name="Трудоустройство", exact=True).click()
    dialog.get_by_label("Период работы", exact=True).click()
    page.get_by_role("option", name="Новый период работы", exact=True).click()
    expect(dialog.get_by_label("Дата увольнения", exact=True)).to_have_value("")
    dialog.get_by_label("Работодатель", exact=True).click()
    page.get_by_role("option", name="Завод", exact=True).click()
    dialog.get_by_label("Дата приёма", exact=True).fill("2026-05-28")
    dialog.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("28.05.2026")
    expect(row).to_contain_text("04.05.2026")
    expect(row.get_by_role("cell", name="Завод", exact=True)).to_have_count(1)
    assert len(journal.employment_periods(admin, "north", employee)) == 2


@pytest.mark.parametrize("multiple", [True, False])
def test_dispatcher_attendance_links_to_salary_for_authorized_users(office, pages, multiple):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, denied = pages
    if multiple:
        username = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
        auth.set_payroll_admin(username)
        sign_in(denied, url, ADMIN, password)
        denied.get_by_role("button", name="Документы", exact=True).click()
        denied.get_by_role("button", name="Табель", exact=True).click()
        expect(denied.get_by_text("Табель фактической работы", exact=True)).to_be_visible()
        expect(denied.get_by_role("button", name="Табель окладников", exact=True)).to_have_count(0)
    else:
        username = "salary-dispatch"
        assert auth.admin_create_user(username=username, password=password, roles=["dispatcher"],
                                      organization_id="north", must_change_password=False)
        auth.set_payroll_delegate(username, organization_id="north", enabled=True)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    admin = auth.create_session(username=ADMIN)
    office_name = "Цех №1" if multiple else "Цех №2"
    journal.save_reference(admin, "organization", office_name, organization_id="north")
    employer = next(r["id"] for r in journal.references(admin) if r["name"] == office_name)
    employee = journal.save_employee(admin, organization_id="north", offline=True, create=True,
                                     display_name=office_name + " Тестов", hire_date="2026-04-01", employer_id=employer)
    MonthlyPayroll(journal).set_salary(auth.create_session(username=username), "north", "2026-04", employee, 48000)
    sign_in(page, url, username, password)
    page.get_by_role("button", name="Документы", exact=True).click()
    page.get_by_role("button", name="Табель", exact=True).click()
    summary = page.get_by_role("dialog").first
    summary.get_by_label("Месяц", exact=True).fill("2026-04")
    summary.get_by_role("button", name="Табель окладников", exact=True).click()
    dialog = page.get_by_role("dialog").last
    if multiple:
        dialog.get_by_label("Организация журнала", exact=True).click()
        page.get_by_role("option", name=ORG, exact=True).click()
        dialog.get_by_role("button", name="Открыть", exact=True).click()
    row = dialog.locator(f"tr[data-employee='{employee}']")
    hours = row.locator("td[data-day='2026-04-06'] input")
    hours.fill("6")
    hours.press("Tab")
    dialog.get_by_role("button", name="Сохранить черновик", exact=True).click()
    expect(row.locator("td.st-draft")).to_have_count(1)
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    expect(summary.get_by_role("row").filter(has_text=office_name)).to_contain_text("6:00")
