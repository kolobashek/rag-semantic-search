from pathlib import Path

from test_employee_access_browser import sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_dispatcher_configures_time_rates_and_shift(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    assert auth.admin_create_user(username="time-manager", password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_delegate("time-manager", organization_id="north", enabled=True)
    token = auth.create_session(username="time-manager")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    sign_in(page, url, "time-manager", password)
    page.get_by_text("Фильтры и действия", exact=True).click()
    page.get_by_role("button", name="Расчёт за месяц", exact=True).click()
    form, child = page.get_by_role("dialog").first, page.get_by_role("dialog").nth(1)
    types = form.get_by_role("button", name="Виды времени", exact=True)
    types.click()
    child.get_by_label("Название", exact=True).fill("Ожидание")
    child.get_by_role("checkbox", name="В реестр заказчика").click()
    child.get_by_role("button", name="Сохранить", exact=True).click()
    expect(types).to_be_enabled()
    form.get_by_role("button", name="Новый тариф", exact=True).click()
    child.get_by_label("Вид времени", exact=True).click()
    page.get_by_role("option", name="Ожидание", exact=True).click()
    child.get_by_role("button", name="За минуту", exact=True).click()
    price = child.get_by_label("Ставка, ₽ за единицу", exact=True)
    price.fill("5.75")
    child.get_by_role("button", name="Сохранить тариф", exact=True).click()
    form.get_by_role("tab", name="Тарифы", exact=True).click()
    row = form.get_by_role("row").filter(has_text="Ожидание")
    expect(row).to_contain_text("5.75")
    expect(row).to_contain_text("мин")
    row.get_by_role("checkbox").click()
    form.get_by_role("button", name="Изменить тариф", exact=True).click()
    price.fill("6")
    child.get_by_role("button", name="Сохранить тариф", exact=True).click()
    expect(row).to_contain_text("6.00")
    page.keyboard.press("Escape")
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form.get_by_label("Ожидание, ч", exact=True).fill("1")
    form.get_by_label("Техдежурство (ОФР), ч", exact=True).fill("2")
    form.get_by_label("Ремонт, ч", exact=True).fill("3")
    expect(form.get_by_text("Ожидание: 1:00 · табель, зарплата, заказчик")).to_be_visible()
    expect(form.get_by_text("Ремонт: 3:00 · табель, зарплата")).to_be_visible()
    expect(form.get_by_text("Техдежурство (ОФР): 2:00 · табель, зарплата, заказчик")).to_be_visible()
    assert any(v["label"] == "Ожидание" and v["bill"] for v in journal.time_types(token, "north").values())
