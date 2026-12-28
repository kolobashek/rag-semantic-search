"""Employment history and duplicate warnings in the dispatcher's employee card."""

from pathlib import Path

from test_employee_access_browser import ADMIN, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.work_shifts_admin import _possible_namesake


def directory(office, page):
    _, url, _, password = office
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("tab", name="Сотрудники").click()
    return desk


def test_saved_card_add_and_edit_period(office, pages):
    from playwright.sync_api import expect

    _, _, auth, _ = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    journal.save_reference(token, "organization", "Компания А", organization_id="north")
    desk = directory(office, page)
    desk.get_by_role("button", name="Добавить сотрудника").click()
    card = page.get_by_role("dialog").nth(1)
    name = card.get_by_label("ФИО", exact=True)
    name.fill("Тестов Пётр Семёнович")
    card.get_by_label("Дата приёма", exact=True).fill("2026-01-03")
    card.get_by_role("button", name="Сохранить", exact=True).click()
    row = desk.get_by_role("row").filter(has_text="Тестов Пётр Семёнович")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника", exact=True).click()
    expect(card.get_by_text("Работодатель не указан")).to_be_visible()
    name.fill("Несохранённое изменение")
    periods = card.get_by_role("button", name="Периоды работы", exact=True)
    periods.click()
    period = page.get_by_role("dialog").nth(2)
    expect(period.get_by_label("Дата приёма", exact=True)).to_have_value("2026-01-03")
    save = period.get_by_role("button", name="Сохранить период", exact=True)
    save.click()
    expect(card.get_by_text("Компания А · с 03.01.2026")).to_be_visible()
    expect(name).to_have_value("Несохранённое изменение")
    periods.click()
    period.get_by_role("row").filter(has_text="Компания А").get_by_role("checkbox").click()
    period.get_by_role("button", name="Изменить период").click()
    period.get_by_label("Дата увольнения", exact=True).fill("2026-02-13")
    save.click()
    label = card.get_by_text("Компания А · 03.01.2026 – 13.02.2026")
    expect(label).to_be_visible()
    card.get_by_role("button", name="Отмена", exact=True).click()
    expect(row).to_contain_text("13.02.2026")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника", exact=True).click()
    expect(label).to_be_visible()
    expect(name).to_have_value("Тестов Пётр Семёнович")


def test_initials_warn_without_automatic_merge_and_archive_is_optional(office, pages):
    from playwright.sync_api import expect

    _, _, auth, _ = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    original = "Семёнов Виктор Иванович"
    key = journal.save_employee(token, offline=True, create=True, display_name=original, organization_id="north")
    desk = directory(office, page)
    desk.get_by_role("button", name="Добавить сотрудника").click()
    card = page.get_by_role("dialog").nth(1)
    name = card.get_by_label("ФИО", exact=True)
    name.fill("Семенов В.И.")
    save = card.get_by_role("button", name="Сохранить", exact=True)
    save.click()
    warning = page.get_by_role("dialog").nth(2)
    expect(warning.get_by_text(original, exact=True)).to_be_visible()
    warning.get_by_role("button", name="Вернуться").click()
    expect(name).to_have_value("Семенов В.И.")
    assert not any(p["display_name"] == "Семенов В.И." for p in journal.employees(token))
    save.click()
    warning.get_by_role("button", name="Это другой сотрудник").click()
    other = desk.get_by_role("row").filter(has_text="Семенов В.И.")
    other.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника", exact=True).click()
    card.get_by_role("checkbox", name="В архиве").click()
    save.click()
    expect(other).to_have_count(0)
    desk.get_by_role("checkbox", name="Показать архив").click()
    expect(other).to_contain_text("Архив")
    assert any(p["username"] == key and p["status"] == "active" for p in journal.employees(token))


def test_namesake_full_names_and_initials():
    assert _possible_namesake("Иванов ИИ", "иванов Иван Иванович")
    assert _possible_namesake("Иванов Иван Иванович", "Иванов и. и.")
    assert not _possible_namesake("Иванов И.П.", "Иванов Иван Иванович")
    assert not _possible_namesake("Иванов Игорь Иванович", "Иванов Иван Иванович")
    assert not _possible_namesake("Иванова И.И.", "Иванов Иван Иванович")


def test_choose_first_employer_on_existing_card(office, pages):
    from playwright.sync_api import expect

    _, _, auth, _ = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    journal.save_reference(token, "organization", "Завод", organization_id="north")
    journal.save_employee(token, offline=True, create=True, display_name="Новый Работник",
                          organization_id="north", hire_date="2024-11-11")
    desk = directory(office, page)
    row = desk.get_by_role("row").filter(has_text="Новый Работник")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника", exact=True).click()
    card = page.get_by_role("dialog").nth(1)
    expect(card.get_by_label("Дата приёма", exact=True)).to_have_value("2024-11-11")
    employer = card.get_by_label("Работодатель", exact=True)
    employer.click()
    page.get_by_role("option", name="Завод", exact=True).click()
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("Завод: с 11.11.2024")
    row.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника", exact=True).click()
    expect(card.get_by_text("Завод · с 11.11.2024")).to_be_visible()
    expect(employer).not_to_be_visible()
