"""Visible journal actions and recovery through the real NiceGUI client."""

from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_select_edit_trash_compare_and_restore(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    page.set_viewport_size({"width": 1562, "height": 780})
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    journal.save_reference(token, "partner", "Северный заказчик", organization_id="north")
    key = journal.save_employee(token, organization_id="north", create=True, offline=True, display_name="Соколов Иван")
    data = dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                shift_number=1, employee=key, workplace="Мост", partner="Первый заказчик", hours=8)
    rows = [journal.save(token, dict(data, equipment=f"Самосвал {i}", waybill_number=f"REST-{i}")) for i in range(2)]
    journal.add_comment(token, "north", "shift", rows[0]["id"], "Уточнить рейс")
    sign_in(page, url, ADMIN, password)
    table = page.locator(".rag-shift-journal")
    records = table.get_by_role("row").filter(has_text="REST-")
    expect(records).to_have_count(2)
    dialog = page.get_by_role("dialog").last

    def button(name, root=page):
        return root.get_by_role("button", name=name, exact=True)

    button(f"Открыть смену №{rows[0]['id']}").click()
    expect(dialog).to_contain_text("Первый заказчик")
    button("Комментарии", dialog).click()
    expect(dialog).to_contain_text("Уточнить рейс")
    button("Закрыть", dialog).click()
    button("Закрыть карточку", dialog).click()
    records.first.get_by_text("Мост", exact=True).dblclick()
    button("Закрыть карточку", dialog).click()
    button("Открыть путевой лист REST-0").click()
    expect(dialog).to_contain_text("Путевой лист · смена")
    button("Закрыть", dialog).click()

    def select_all():
        for i in (0, 1):
            records.nth(i).get_by_role("checkbox").click()
        expect(button("Изменить выбранные")).to_be_enabled()

    select_all()
    button("Изменить выбранные").click()
    dialog.get_by_role("checkbox", name="Контрагент", exact=True).click()
    dialog.get_by_label("Новый контрагент", exact=True).fill("Северный")
    page.get_by_role("option", name="Северный заказчик").click()
    button("Проверить изменения", dialog).click()
    expect(dialog).to_contain_text("Изменится смен: 2 из 2")
    button("Подтвердить изменения", dialog).click()
    expect(records.filter(has_text="Северный заказчик")).to_have_count(2)
    select_all()
    page.get_by_role("button", name="Другие действия с выбранными сменами", exact=True).click()
    button("Удалить выбранные").click()
    button("В корзину", dialog).click()
    expect(records).to_have_count(0)
    replacement = journal.save(token, dict(data, equipment="Самосвал 0", waybill_number="NEW-0", hours=5))
    page.get_by_role("button", name="Ещё", exact=True).click()
    button("Корзина").click()
    deleted = dialog.get_by_role("row").filter(has_text="REST-")
    expect(deleted).to_have_count(2)
    for i in (0, 1):
        deleted.nth(i).get_by_role("checkbox").click()
    button("Восстановить выбранные", dialog).click()
    expect(dialog).to_contain_text("Сравнение смен")
    expect(dialog).to_contain_text("NEW-0")
    expect(dialog).to_contain_text("Северный заказчик")
    page.screenshot(path=str(tmp_path / "compare.png"), animations="disabled")
    button("Оставить как есть", dialog).click()
    expect(deleted).to_have_count(2)
    assert journal.get(token, replacement["id"])["work_minutes"] == 300
    button("Восстановить выбранные", dialog).click()
    button("Заменить и восстановить", dialog).click()
    expect(dialog.get_by_role("row").filter(has_text="NEW-0")).to_have_count(1)
    button("Закрыть", dialog).click()
    expect(records).to_have_count(2)
    button(f"Открыть смену №{rows[0]['id']}").click()
    button("История", dialog).click()
    expect(dialog).to_contain_text("Восстановлена")
    button("Закрыть", dialog).click()
    button("Закрыть карточку", dialog).click()
    records.first.get_by_role("checkbox").click()
    page.get_by_role("button", name="Другие действия с выбранными сменами", exact=True).click()
    button("Удалить смену").click()
    button("В корзину", dialog).click()
    expect(records).to_have_count(1)
    page.get_by_role("button", name="Ещё", exact=True).click()
    button("Корзина").click()
    deleted.get_by_role("cell").filter(has_text="REST-").dblclick()
    expect(dialog).to_contain_text("Пересечение по времени")
    toggle = dialog.get_by_role("checkbox", name="Переместить действующую смену", exact=False)
    expect(toggle).not_to_be_checked()
    toggle.click()
    expect(button("Заменить и восстановить", dialog)).to_be_enabled()
    toggle.click()
    button("Восстановить", dialog).click()
    button("Закрыть", dialog).click()
    expect(records).to_have_count(2)

    button("Ещё").click()
    button("Справочники").click()
    dialog.get_by_role("tab", name="История всех путевых").click()
    events = dialog.get_by_role("row").filter(has_text="Восстановление")
    expect(events).to_have_count(3)
    events.first.get_by_role("cell", name="Восстановление", exact=True).dblclick()
    expect(dialog).to_contain_text("Удалена")
    button("Закрыть", dialog).click()
    events.last.get_by_role("checkbox").click()
    button("Открыть изменение", dialog).click()
    expect(dialog).to_contain_text("Удалена")
