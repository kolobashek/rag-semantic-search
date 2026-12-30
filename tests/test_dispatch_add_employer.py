"""Create a waybill employer from a dispatcher form without losing edited dates."""

from pathlib import Path

from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_employee_access_browser import sign_in

from rag_catalog.core.work_shifts import WorkShiftJournal


def _directory(page, url, username, password):
    sign_in(page, url, username, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("tab", name="Сотрудники", exact=True).click()
    return desk


def _create_employer(page, name):
    from playwright.sync_api import expect

    editor = page.get_by_role("dialog").last
    editor.get_by_role("button", name="Добавить организацию", exact=True).click()
    child = page.get_by_role("dialog").last
    child.get_by_label("Название", exact=True).fill(name)
    child.get_by_role("button", name="Сохранить", exact=True).click()
    expect(editor.locator(".q-select").filter(has_text="Работодатель")).to_contain_text(name)


def test_new_employee_creates_scoped_employer_and_keeps_date(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    root = next(u["username"] for u in auth.list_users() if u["is_platform_admin"])
    token = auth.create_session(username=root)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for key in ("first", "second"):
        assert auth.create_employee_organization(admin_username=root, organization_id=key, name="Журнал " + key)["ok"]
    before = journal.organizations(token, manage=True)
    employer = "Северная мастерская"
    journal.save_reference(token, "organization", employer, organization_id="first")
    desk = _directory(page, url, root, password)
    desk.get_by_role("button", name="Добавить сотрудника", exact=True).click()
    card = page.get_by_role("dialog").last
    add = card.get_by_role("button", name="Добавить организацию", exact=True)
    expect(add).to_be_disabled()
    card.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name="Журнал second", exact=True).click()
    expect(add).to_be_enabled()
    name = "Тестовый сотрудник"
    card.get_by_label("ФИО", exact=True).fill(name)
    day = card.get_by_label("Дата приёма", exact=True)
    day.fill("2026-03-15")
    _create_employer(page, employer)
    expect(day).to_have_value("2026-03-15")
    expect(card.get_by_label("ФИО", exact=True)).to_have_value(name)
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(desk.get_by_role("row").filter(has_text=name)).to_contain_text(employer)
    assert journal.organizations(token, manage=True) == before
    refs = {r["organization_id"]: r["id"] for r in journal.references(token) if r["name"] == employer}
    assert set(refs) == {"first", "second"}
    employee, = journal.users(token, organization_id="second", organization=employer, work_date="2026-03-15")
    period, = journal.employment_periods(token, "second", employee)
    assert period["employer_id"] == refs["second"]
    assert period["hired_on"] == "2026-03-15"


def test_dispatcher_adds_first_employer_in_periods_and_keeps_both_dates(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    user = "employer-dispatch"
    assert auth.admin_create_user(username=user, password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=user)
    name = "Сотрудник без периода"
    employee = journal.save_employee(token, organization_id="north", offline=True, create=True, display_name=name)
    desk = _directory(page, url, user, password)
    row = desk.get_by_role("row").filter(has_text=name)
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Периоды работы", exact=True).click()
    card = page.get_by_role("dialog").last
    empty = card.get_by_text("В справочнике нет действующих организаций", exact=False)
    expect(empty).to_be_visible()
    start = card.get_by_label("Дата приёма", exact=True)
    end = card.get_by_label("Дата увольнения", exact=True)
    start.fill("2026-04-04")
    end.fill("2026-04-19")
    _create_employer(page, "Новый завод")
    expect(empty).to_be_hidden()
    expect(start).to_have_value("2026-04-04")
    expect(end).to_have_value("2026-04-19")
    card.get_by_role("button", name="Сохранить период", exact=True).click()
    expect(row).to_contain_text("Новый завод: 04.04.2026 – 19.04.2026")
    period, = journal.employment_periods(token, "north", employee)
    assert (period["employer"], period["hired_on"], period["dismissed_on"]) == (
        "Новый завод", "2026-04-04", "2026-04-19")
    desk.get_by_role("button", name="Добавить сотрудника", exact=True).click()
    card.get_by_label("Работодатель", exact=True).click()
    expect(page.get_by_role("option", name="Новый завод", exact=True)).to_be_visible()
