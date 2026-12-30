"""Driver assignments in the employee directory and shared grouped lists."""

from pathlib import Path

from nicegui import Client, ui
from test_employee_access_browser import ADMIN, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.list_table import ListTable
from rag_catalog.ui.work_shifts_admin import _staff_rows


def test_staff_groups_stay_with_their_own_journal():
    orgs = {"west": "Запад", "east": "Восток"}
    person = dict(username="driver", organization_ids=list(orgs), status="active", hire_dates={"east": "2025-03-15"},
                  driver_groups={"west": {"id": "west:car", "name": "Водитель легкового автомобиля"}},
                  employment_periods=[])
    west, east = _staff_rows([person], orgs, False)
    assert (west["group_scopes"], west["driver_group_name"], west["hire_date_label"]) == (
        ["west"], "Водитель легкового автомобиля", "—")
    assert (east["group_scopes"], east["driver_group_name"], east["hire_date_label"]) == (
        ["east"], "Без должности", "15.03.2025")
    assert west["organization_ids"] == east["organization_ids"] == list(orgs)
    assert west["staff_key"] != east["staff_key"]


def test_group_counts_include_filtered_rows_beyond_the_visible_page():
    client = Client(ui.page("/test-driver-group-list"))
    try:
        with client:
            rows = [dict(id=i, group="А" if i % 2 else "Б") for i in range(24)]
            table = ListTable(columns=[dict(name=k, field=k, label=k) for k in ("id", "group")],
                              rows=rows, row_key="id", pagination=10, selection="multiple", group_by="group")
            table._sort("id")
            table._sort("id")
            table.group_by("group")
            assert [r["id"] for r in table.props["rows"]] == list(range(23, 3, -2))
            assert table.columns[0]["groupHeads"] == {"0": {"label": "А", "count": 12}}
            table._go(1)
            assert table.columns[0]["groupHeads"] == {
                "0": {"label": "А", "count": 12}, "2": {"label": "Б", "count": 12}}
            table._select(table.props["rows"][:2])
            table._filter("group", "Б")
            assert len(table.filtered_rows) == 12 and not table.selected
            table.group_by(None)
            assert table.filtered_rows == list(reversed(rows[::2]))
            assert "groupHeads" not in table.columns[0]
            assert "body" not in table.slots
    finally:
        client.delete()


def test_position_directory_creates_renames_and_archives_accountant(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("tab", name="Должности", exact=True).click()
    desk.get_by_role("button", name="Добавить должность", exact=True).click()
    editor = page.get_by_role("dialog").last
    expect(editor.get_by_label("День выплаты", exact=True)).to_be_hidden()
    name = editor.get_by_label("Должность", exact=True)
    save = editor.get_by_role("button", name="Сохранить", exact=True)
    name.fill("Бухгалтер")
    save.click()
    row = desk.get_by_role("row").filter(has_text="Бухгалтер")
    expect(row.get_by_role("cell", name="Бухгалтер", exact=True)).to_have_count(1)
    expect(desk.get_by_role("columnheader").filter(has_text="В квитке")).to_have_count(0)
    row.dblclick()
    name.fill("Старший бухгалтер")
    save.click()
    renamed = desk.get_by_role("row").filter(has_text="Старший бухгалтер")
    expect(renamed.get_by_role("cell", name="Старший бухгалтер", exact=True)).to_have_count(1)
    renamed.get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить должность", exact=True).click()
    editor.get_by_role("checkbox", name="В архиве", exact=True).click()
    save.click()
    expect(renamed).to_contain_text("Архив")
    saved = [r for r in journal.driver_groups(token, "north") if "бухгалтер" in r["name"].casefold()]
    assert len(saved) == 1 and saved[0]["archived"]
    assert saved[0]["name"] == saved[0]["title"] == "Старший бухгалтер"


def test_driver_group_card_and_grouped_selection(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    name = "Тестовый водитель"
    group = "Водитель легкового автомобиля"
    emp = journal.save_employee(token, organization_id="north", create=True, offline=True, display_name=name)
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("tab", name="Сотрудники").click()
    row = desk.get_by_role("row").filter(has_text=name)
    expect(row).to_contain_text("Без должности")
    row.get_by_text(name, exact=True).dblclick()
    card = page.get_by_role("dialog").last
    card.get_by_label("Должность", exact=True).click()
    page.get_by_role("option", name=group, exact=True).click()
    card.get_by_label("Действует с", exact=True).fill("2025-06-01")
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text(group)
    desk.get_by_text("По должностям", exact=True).click()
    expect(desk.locator(".rag-list-group").filter(has_text=group)).to_have_count(1)
    row.get_by_role("checkbox").click()
    expect(desk.get_by_role("button", name="Изменить сотрудника", exact=True)).to_be_visible()
    row.get_by_text(name, exact=True).dblclick()
    expect(card.get_by_text("В должности с 01.06.2025", exact=True)).to_be_visible()
    expect(card.get_by_label("Действует с", exact=True)).to_be_hidden()
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(page.get_by_role("dialog")).to_have_count(1)
    saved = next(r for r in journal.employees(token) if r["username"] == emp)
    assert saved["driver_groups"]["north"]["since"] == "2025-06-01"
    page.set_viewport_size({"width": 390, "height": 840})
    heading = desk.locator(".rag-list-group").filter(has_text=group)
    expect(heading).to_be_visible()
    desk.get_by_text("По должностям", exact=True).click()
    expect(heading).to_have_count(0)
    row.get_by_text(name, exact=True).dblclick()
    card.get_by_label("Должность", exact=True).click()
    page.get_by_role("option", name="Без должности", exact=True).click()
    card.get_by_label("Действует с", exact=True).fill("2025-06-02")
    card.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("Без должности")
