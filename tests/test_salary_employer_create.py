"""Adding an employer from payroll is scoped to the current journal."""

from pathlib import Path

import pytest
from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_payroll_creates_only_employers_in_its_journal(payroll):
    journal, service, tokens = payroll
    owner, dispatcher = tokens["cloud"], tokens["dispatch"]
    assert journal.auth.create_employee_organization(admin_username="admin", organization_id="south", name="Юг")["ok"]
    for token in (tokens["driver"], dispatcher):
        with pytest.raises(PermissionError):
            service.create_employer(token, "default", "Цех")
    journal.auth.set_payroll_delegate("dispatch", organization_id="default", enabled=True)
    with pytest.raises(PermissionError):
        service.create_employer(dispatcher, "south", "Цех")
    created = service.create_employer(dispatcher, "default", "   Главный   цех ")
    assert created["name"] == "Главный цех"
    assert service.employment_options(owner, "default")["employers"][created["id"]] == created["name"]
    other = service.create_employer(owner, "south", created["name"])
    assert other["id"] != created["id"]
    assert created["id"] not in service.employment_options(owner, "south")["employers"]
    assert not service.employment_options(owner, "default")["periods"]
    with pytest.raises(PermissionError):
        journal.save_reference(owner, "equipment", "Машина")
    with pytest.raises(PermissionError):
        journal.save_reference(owner, "organization", "Организация")


def test_payroll_rejects_invalid_and_duplicate_employers(payroll):
    journal, service, tokens = payroll
    scope = tokens["cloud"], "default"
    for bad in (None, {}, "", "  ", "\x00", "А" * 201):
        with pytest.raises(ValueError):
            service.create_employer(*scope, bad)
    row = service.create_employer(*scope, "Площадка №2")
    with pytest.raises(ValueError, match="уже есть"):
        service.create_employer(*scope, "площадка  №2")
    record = next(r for r in journal.references(tokens["dispatch"]) if r["id"] == row["id"])
    assert record["kind"] == "organization"
    journal.save_reference(tokens["dispatch"], "organization", row["name"], record_id=row["id"],
                           revision=record["revision"], archived=True)
    with pytest.raises(ValueError, match="в архиве"):
        service.create_employer(*scope, "ПЛОЩАДКА №2")
    assert row["id"] not in service.employment_options(*scope)["employers"]


def test_add_employer_from_salary_and_timesheet_preserves_form(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    user = "employer-owner"
    assert auth.admin_create_user(username=user, password=password, roles=["user"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_owner(user)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    admin = auth.create_session(username=ADMIN)
    name = "Петров Пётр"
    person = journal.save_employee(admin, organization_id="north", offline=True, create=True, display_name=name)
    sign_in(page, url, user, password)
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    view.get_by_label("Расчётный месяц", exact=True).fill("2026-03")
    view.get_by_role("button", name="Настройки зарплаты", exact=True).click()
    page.get_by_role("button", name="Оклад и тарифы", exact=True).click()
    form = page.get_by_role("dialog").last
    form.get_by_label("Сотрудник", exact=True).click()
    page.get_by_role("option", name=name, exact=True).click()
    form.get_by_role("radio", name="Оклад", exact=True).click()
    form.get_by_label("Оклад, ₽", exact=True).fill("51000")
    form.get_by_label("Дата приёма", exact=True).fill("2026-03-03")
    form.get_by_label("Дата увольнения", exact=True).fill("2026-03-20")
    form.get_by_role("button", name="Добавить организацию", exact=True).click()
    expect(form).to_contain_text(ORG)
    form.get_by_label("Название организации", exact=True).fill("Первый цех")
    form.get_by_role("button", name="Добавить", exact=True).click()
    expect(form.get_by_label("Оклад, ₽", exact=True)).to_have_value("51000")
    expect(form.get_by_label("Дата приёма", exact=True)).to_have_value("2026-03-03")
    expect(form.get_by_label("Дата увольнения", exact=True)).to_have_value("2026-03-20")
    assert not journal.employment_periods(admin, "north", person)
    form.get_by_role("button", name="Сохранить", exact=True).click()
    expect(view.get_by_role("row").filter(has_text=name)).to_contain_text("Первый цех")
    view.get_by_role("button", name="Табель", exact=True).click()
    sheet = page.get_by_role("dialog").first
    row = sheet.locator(f"tr[data-employee='{person}']")
    row.get_by_role("button", name=f"Трудоустройство · {name}", exact=True).click()
    form.get_by_label("Период работы", exact=True).click()
    page.get_by_role("option", name="Новый период работы", exact=True).click()
    form.get_by_label("Дата приёма", exact=True).fill("2026-03-22")
    form.get_by_role("button", name="Добавить организацию", exact=True).click()
    form.get_by_label("Название организации", exact=True).fill("ПЕРВЫЙ ЦЕХ")
    form.get_by_role("button", name="Добавить", exact=True).click()
    expect(form).to_contain_text("уже есть")
    form.get_by_label("Название организации", exact=True).fill("Второй цех")
    form.get_by_role("button", name="Добавить", exact=True).click()
    expect(form.get_by_label("Дата приёма", exact=True)).to_have_value("2026-03-22")
    form.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("Второй цех")
    periods = journal.employment_periods(admin, "north", person)
    assert {p["employer"] for p in periods} == {"Первый цех", "Второй цех"}
