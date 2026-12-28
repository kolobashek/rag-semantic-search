from pathlib import Path

from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_employee_access_browser import sign_in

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
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    form, child = page.locator(".rag-payroll-view"), page.get_by_role("dialog").first
    form.get_by_role("tab", name="Тарифы", exact=True).click()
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
    row = form.get_by_role("row").filter(has_text="Ожидание")
    expect(row).to_contain_text("5.75")
    expect(row).to_contain_text("мин")
    row.get_by_role("checkbox").click()
    form.get_by_role("button", name="Изменить тариф", exact=True).click()
    price.fill("6")
    child.get_by_role("button", name="Сохранить тариф", exact=True).click()
    expect(row).to_contain_text("6.00")
    form.get_by_role("button", name="Новый тариф", exact=True).click()
    child.get_by_role("button", name="Рейсы", exact=True).click()
    child.get_by_label("Расчёт за смену", exact=True).click()
    page.get_by_role("option", name="До нормы пропорционально, далее доплата").click()
    child.get_by_label("За полную норму, ₽", exact=True).fill("6500")
    child.get_by_label("Норма рейсов за смену", exact=True).fill("15")
    child.get_by_label("За каждый рейс сверх нормы, ₽", exact=True).fill("200")
    child.get_by_role("button", name="Сохранить тариф", exact=True).click()
    trip = form.get_by_role("row").filter(has_text="пропорционально")
    expect(trip).to_contain_text("6500.00")
    trip.get_by_role("checkbox").click()
    form.get_by_role("button", name="Изменить тариф", exact=True).click()
    child.get_by_label("За каждый рейс сверх нормы, ₽", exact=True).fill("250")
    child.get_by_role("button", name="Сохранить тариф", exact=True).click()
    expect(trip).to_contain_text("250.00")
    rates = form.get_by_role("table").filter(has_text="пропорционально")
    rates.get_by_role("button", name="Сортировать: Ставка, ₽", exact=True).click()
    expect(rates.locator("tbody tr").first).to_contain_text("6.00")
    rates.get_by_role("button", name="Сортировать: Ставка, ₽", exact=True).click()
    expect(rates.locator("tbody tr").first).to_contain_text("6500.00")
    rates.get_by_role("button", name="Фильтр: Техника", exact=True).click()
    page.get_by_role("option", name="Вся техника", exact=True).click()
    expect(trip).to_contain_text("Вся техника")
    form.get_by_role("button", name="Новый тариф", exact=True).click()
    child.get_by_role("button", name="Другой вид", exact=True).click()
    expect(child.get_by_text("Тариф «Другой вид» нельзя редактировать.", exact=False)).to_be_visible()
    child.get_by_label("Вид работы", exact=True).fill("Погрузка")
    price.fill("130")
    child.get_by_role("button", name="Сохранить тариф", exact=True).click()
    form.get_by_role("cell", name="Погрузка", exact=True).dblclick()
    expect(form.get_by_role("button", name="Изменить тариф", exact=True)).to_be_disabled()
    expect(form.get_by_text("Тариф «Другой вид» нельзя редактировать.", exact=False)).to_be_visible()
    page.locator('.rag-nav-tab[data-rag-usage="navigation.shifts"]').click()
    form = page.get_by_role("dialog").first
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form.get_by_label("Работа без ремонта и дежурства, ч", exact=True).fill("11")
    form.get_by_role("button", name="Распределить по объектам").click()
    expect(form.get_by_label("Дополнительный объект", exact=True)).to_be_visible()
    form.get_by_label("Часы", exact=True).fill("6")
    expect(form.get_by_text("Выберите дополнительный объект")).to_be_visible()
    form.locator("button").filter(has_text="close").last.click()
    expect(form.get_by_label("Дополнительный объект", exact=True)).to_have_count(0)
    expect(form.get_by_label("Перегон, ч", exact=True)).to_be_visible()
    form.get_by_label("Ожидание, ч", exact=True).fill("1")
    form.get_by_label("Техдежурство (ОФР), ч", exact=True).fill("2")
    form.get_by_label("Ремонт, ч", exact=True).fill("3")
    expect(form.get_by_text("Ожидание: 1:00 · табель, зарплата, заказчик")).to_be_visible()
    expect(form.get_by_text("Ремонт: 3:00 · табель, зарплата")).to_be_visible()
    expect(form.get_by_text("Техдежурство (ОФР): 2:00 · табель, зарплата, заказчик")).to_be_visible()
    assert any(v["label"] == "Ожидание" and v["bill"] for v in journal.time_types(token, "north").values())


def test_dispatcher_saves_site_split(office, pages):
    import json
    from datetime import date

    from playwright.sync_api import expect
    from test_employee_access_browser import ADMIN

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for site in ("База", "ЦТК"):
        journal.save_reference(token, "workplace", site, organization_id="north")
    journal.save_reference(token, "equipment", "Машина", organization_id="north",
                           equipment_category="truck", licence_kind="road", licence_mark="C")
    assert auth.admin_create_user(username="split-driver", display_name="Водитель", password=password,
                                  roles=["driver"], organization_id="north", must_change_password=False)
    journal.set_categories(token, "north", "split-driver", ["truck"],
                           licences={"road": dict(marks=["C"], since="2020-01-01", until="2090-01-01")})
    sign_in(page, url, ADMIN, password)
    page.get_by_role("button", name="Новая смена", exact=True).click()
    form = page.get_by_role("dialog")
    for field, name in (("Фактически отработал", "Водитель"), ("Фактическая техника / госномер", "Машина"),
                        ("Объект", "База")):
        form.get_by_label(field, exact=True).click()
        page.get_by_role("option", name=name, exact=True).click()
    form.get_by_label("Работа без ремонта и дежурства, ч", exact=True).fill("11")
    form.get_by_role("button", name="Распределить по объектам").click()
    form.get_by_label("Дополнительный объект", exact=True).click()
    page.get_by_role("option", name="ЦТК", exact=True).click()
    form.get_by_label("Часы", exact=True).fill("6")
    expect(form.get_by_text("База: 5 ч 00 мин")).to_be_visible()
    form.get_by_role("button", name="Сохранить", exact=True).click()
    expect(form).to_be_hidden()
    today = date.today().isoformat()
    row, = journal.list(token, date_from=today, date_to=today)["rows"]
    assert json.loads(row["workplace_parts"]) == [dict(workplace="База", minutes=300), dict(workplace="ЦТК", minutes=360)]
