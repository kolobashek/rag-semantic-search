"""A payroll owner can maintain and assign driver groups without a dispatcher role."""

from pathlib import Path

import pytest
from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture(scope="module")
def owner(office):
    _, _, auth, password = office
    assert auth.admin_create_user(username="group-owner", password=password, roles=["user"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_owner("group-owner")
    return auth.create_session(username="group-owner")


def test_payroll_owner_creates_and_assigns_group(office, pages, owner):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    admin = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    payroll = MonthlyPayroll(journal)
    drivers = {}
    for name in ("Алексеев Тест", "Белов Тест"):
        driver = journal.save_employee(admin, organization_id="north", offline=True, create=True, display_name=name)
        drivers[name] = driver
        payroll.add_item(owner, "north", "2025-03", driver, "bonus", 100, "Тест")

    sign_in(page, url, "group-owner", password)
    payroll_view = page.locator(".rag-payroll-view")
    payroll_view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    payroll_view.get_by_label("Расчётный месяц", exact=True).fill("2025-03")
    payroll_view.get_by_role("tab", name="Тарифы", exact=True).click()
    payroll_view.get_by_role("button", name="Должности", exact=True).click()
    manager = page.get_by_role("dialog").first
    expect(manager.get_by_role("tab", name="Справочник", exact=True)).to_have_attribute("aria-selected", "true")
    manager.get_by_role("button", name="Добавить должность", exact=True).click()
    modal = page.get_by_role("dialog").last
    group = "Водители автобусов"
    modal.get_by_label("Должность", exact=True).fill(group)
    title = modal.get_by_label("Должность в квитке", exact=True)
    expect(title).to_be_hidden()
    modal.get_by_role("checkbox", name="Другое название в квитке", exact=True).click()
    expect(title).to_have_value(group)
    title.fill("Водитель автобуса")
    modal.get_by_role("button", name="Сохранить", exact=True).click()
    expect(manager.get_by_role("row").filter(has_text=group)).to_have_count(1)
    expect(manager.get_by_role("row").filter(has_text=group)).to_contain_text("Водитель автобуса")

    manager.get_by_role("tab", name="Назначения", exact=True).click()
    since = "2025-03-07"
    manager.get_by_label("Действует с", exact=True).fill(since)
    for name in drivers:
        person = manager.get_by_role("row").filter(has_text=name)
        expect(person).to_contain_text("Без должности")
        person.get_by_role("checkbox").click()
    manager.get_by_role("button", name="Назначить должность", exact=True).click()
    modal.get_by_label("Должность", exact=True).click()
    page.get_by_role("option", name=group, exact=True).click()
    modal.get_by_role("button", name="Подтвердить", exact=True).click()
    for name in drivers:
        expect(manager.get_by_role("row").filter(has_text=name)).to_contain_text(group)
    assigned = next(g for g in journal.driver_groups(owner, "north") if g["name"] == group)
    assert assigned["title"] == "Водитель автобуса"
    for day, expected in (("2025-03-06", ""), (since, assigned["id"])):
        roster = journal.driver_group_roster(owner, "north", day)
        actual = {r["employee"]: r["driver_group"] for r in roster if r["employee"] in drivers.values()}
        assert actual == {employee: expected for employee in drivers.values()}
    manager.get_by_role("button", name="Закрыть", exact=True).click()
    payroll_view.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    expect(payroll_view.get_by_role("row").filter(has_text=group)).to_have_count(2)


def test_suggestions_require_confirmation_and_exclude_discrepancies(office, pages, owner):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    admin = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for name, category in (("Иванов Тест", "truck"), ("Петров Тест", "car")):
        key = journal.save_employee(admin, organization_id="north", offline=True, create=True, display_name=name,
                                    categories=[category])
        with journal._connection() as conn:
            conn.execute("INSERT INTO shift_driver_suggestions VALUES(?,?,?,?,?)",
                         ("north", key, "north:truck", "Ведомость и квиток", 0))

    sign_in(page, url, "group-owner", password)
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    view.get_by_role("tab", name="Тарифы", exact=True).click()
    view.get_by_role("button", name="Должности", exact=True).click()
    manager = page.get_by_role("dialog").first
    manager.get_by_role("tab", name="Назначения", exact=True).click()
    expect(manager.get_by_role("row").filter(has_text="Петров Тест")).to_contain_text("Проверить")
    manager.get_by_role("button", name="Выбрать предложения").click()
    manager.get_by_role("button", name="Применить предложения").click()
    preview = page.get_by_role("dialog").last
    expect(preview).to_contain_text("Иванов Тест")
    expect(preview).not_to_contain_text("Петров Тест")
    def assigned():
        return [r["name"] for r in journal.driver_group_roster(owner, "north", "2099-01-01")
                if r["driver_group"] == "north:truck"]

    assert not assigned()
    preview.get_by_role("button", name="Подтвердить").click()
    expect(manager.get_by_role("row").filter(has_text="Иванов Тест")).to_contain_text("Назначено")
    assert assigned() == ["Иванов Тест"]
