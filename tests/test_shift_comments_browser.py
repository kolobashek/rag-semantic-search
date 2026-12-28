from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_private_comment_dialog_and_driver_isolation(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, driver = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    assert auth.admin_create_user(username="comment-driver", display_name="Водитель теста", password=password,
                                  roles=["driver"], organization_id="north", must_change_password=False)
    row = journal.save(token, dict(organization=ORG, employee="comment-driver", organization_id="north",
                                   work_date=date.today().isoformat(), shift_number=1, equipment="Автомобиль",
                                   partner="Заказчик", workplace="Склад", hours=8, waybill_number="TEST-11"))
    sign_in(page, url, ADMIN, password)
    page.get_by_role("row").filter(has_text="TEST-11").get_by_role("checkbox").click()
    page.get_by_role("button", name="Другие действия с выбранными сменами", exact=True).click()
    page.get_by_role("button", name="Комментарии к смене", exact=True).click()
    dialog = page.get_by_role("dialog").last
    dialog.get_by_label("Новый комментарий").fill("Проверить <b>табель</b>")
    dialog.get_by_role("button", name="Добавить", exact=True).click()
    expect(dialog.get_by_text("Проверить <b>табель</b>", exact=True)).to_be_visible()
    expect(dialog.get_by_text(ADMIN, exact=False)).to_be_visible()
    page.emulate_media(media="print")
    expect(page.get_by_text("Проверить <b>табель</b>", exact=True)).to_be_hidden()
    page.emulate_media(media="screen")
    expect(dialog.get_by_text("Проверить <b>табель</b>", exact=True)).to_be_visible()
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    page.get_by_role("button", name="Изменить смену", exact=True).click()
    page.get_by_role("button", name="Комментарии", exact=True).click()
    expect(dialog.get_by_text("Проверить <b>табель</b>", exact=True)).to_be_visible()
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    dialog.get_by_role("button", name="Отмена", exact=True).click()
    page.get_by_role("button", name="Оформить путевой лист").click()
    expect(dialog.get_by_role("button", name="Комментарии", exact=True)).to_be_disabled()
    dialog.get_by_label("Бланк", exact=True).click()
    page.get_by_role("option", name="Автокран", exact=True).click()
    dialog.get_by_role("button", name="Комментарии", exact=True).click()
    expect(dialog.get_by_text("Пока нет комментариев")).to_be_visible()
    assert journal.get(token, row["id"])["revision"] == row["revision"]
    sign_in(driver, url, "comment-driver", password)
    driver.get_by_role("row").filter(has_text="TEST-11").get_by_role("checkbox").click()
    expect(driver.get_by_role("button", name="Комментарии к смене")).to_have_count(0)
    driver.get_by_role("button", name="Изменить смену", exact=True).click()
    expect(driver.get_by_label("Комментарий для печати и выгрузки")).to_have_value("")
    expect(driver.get_by_role("button", name="Комментарии", exact=True)).to_have_count(0)


def test_employee_and_equipment_card_comments(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    offline = journal.save_employee(token, offline=True, create=True, display_name="Петров Т.Т.", organization_id="north")
    journal.save_reference(token, "equipment", "Машина 27", organization_id="north")
    eq = next(r for r in journal.references(token) if r["name"] == "Машина 27")
    journal.add_comment(token, "north", "equipment", eq["id"], "Осмотр 27")
    journal.add_comment(token, "north", "employee", offline, "Проверка стажа")
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Ещё", exact=True).click()
    page.get_by_role("button", name="Справочники", exact=True).click()
    desk = page.get_by_role("dialog").first
    desk.get_by_role("row").filter(has_text="Машина 27").get_by_role("checkbox").click()
    desk.get_by_role("button", name="Комментарии к записи").click()
    thread = page.get_by_role("dialog").last
    expect(thread.get_by_text("Осмотр 27", exact=True)).to_be_visible()
    thread.get_by_role("button", name="Закрыть", exact=True).click()
    desk.get_by_role("tab", name="Сотрудники").click()
    desk.get_by_role("row").filter(has_text="Петров Т.Т.").get_by_role("checkbox").click()
    desk.get_by_role("button", name="Изменить сотрудника").click()
    page.get_by_role("dialog").last.get_by_role("button", name="Комментарии", exact=True).click()
    expect(thread.get_by_text("Проверка стажа", exact=True)).to_be_visible()
    expect(thread.get_by_text("Осмотр 27", exact=True)).to_have_count(0)
