"""Use an isolated journal to exercise private and dispatch views of one machine."""

from pathlib import Path

from test_employee_access_browser import ADMIN, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.fleet import FleetRegister
from rag_catalog.core.work_shifts import WorkShiftJournal


def test_fleet_specifications_on_new_card_and_phone(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    clerk, _ = pages
    assert auth.admin_create_user(username="techclerk", password=password, roles=["fleet"], organization_id="north",
                                  platform_admin=False, must_change_password=False)
    sign_in(clerk, url, "techclerk", password)
    clerk.wait_for_url(url + "/fleet", timeout=12000)
    clerk.set_default_timeout(10000)
    clerk.get_by_role("button", name="Добавить машину").click()
    clerk.get_by_label("Марка и модель").fill("Погрузчик")
    clerk.get_by_role("tab", name="Характеристики").click()
    clerk.get_by_label("Длина", exact=True).fill("6 250")
    clerk.get_by_label("Разрешённая максимальная масса", exact=True).fill("12 500")
    clerk.get_by_label("Объём ковша", exact=True).fill("2,75")
    clerk.get_by_role("button", name="Добавить характеристику").click()
    clerk.get_by_label("Название", exact=True).fill("Размер шин")
    clerk.get_by_label("Значение", exact=True).fill("20.5 R25")
    clerk.get_by_role("button", name="Сохранить", exact=True).click()
    clerk.get_by_role("button", name="Погрузчик", exact=True).click()
    clerk.get_by_text("Характеристики", exact=True).click()
    expect(clerk.get_by_text("2,75 м³", exact=True)).to_be_visible()
    expect(clerk.get_by_text("12500 кг", exact=True)).to_be_visible()
    expect(clerk.get_by_text("20.5 R25", exact=True)).to_be_visible()
    clerk.get_by_role("button", name="Изменить характеристики").click()
    expect(clerk.get_by_label("Длина", exact=True)).to_have_value("6250")
    clerk.evaluate("document.fonts.ready")
    clerk.evaluate("""Promise.all(document.getAnimations().filter(a =>
        a.effect.getTiming().iterations === 1).map(a => a.finished.catch(() => {})))""")
    clerk.screenshot(path=tmp_path / "specs-desktop.png")
    clerk.set_viewport_size({"width": 390, "height": 844})
    dialog = clerk.get_by_role("dialog").last
    expect(dialog.get_by_label("Объём ковша", exact=True)).to_have_value("2,75")
    dialog.get_by_label("Название", exact=True).scroll_into_view_if_needed()
    clerk.screenshot(path=tmp_path / "specs-phone.png")
    assert dialog.locator(".q-tab-panel").filter(visible=True).evaluate("el => el.scrollWidth <= el.clientWidth + 2")
    dialog.get_by_role("button", name="Убрать характеристику").click()
    dialog.get_by_label("Объём ковша", exact=True).fill("3.5")
    dialog.get_by_role("button", name="Сохранить", exact=True).click()
    expect(clerk.get_by_role("dialog")).to_have_count(1)
    clerk.get_by_text("Характеристики", exact=True).click()
    expect(clerk.get_by_text("3,5 м³", exact=True)).to_be_visible()
    expect(clerk.get_by_text("Размер шин", exact=True)).to_have_count(0)


def test_fleet_registration_and_scans_are_separate_from_dispatch(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    clerk, dispatcher = pages
    for login, role in (("registrar", "fleet"), ("operator", "dispatcher")):
        assert auth.admin_create_user(username=login, password=password, roles=[role], organization_id="north",
                                      platform_admin=False, must_change_password=False)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    journal.save_reference(token, "equipment", "Грейдер", registration_number="1234 ХХ 54", organization_id="north")
    store = FleetRegister(journal)
    mid = store.machines(token)[0]["id"]
    store.record(token, mid, dict(kind="inspection", party="Испытатель", day="2023-01-03", due="2024-01-03"))
    with journal._connection() as db:
        db.execute("""INSERT INTO fleet_entries(equipment_id,kind,day,due,author,created_at,note)
                      VALUES(?,'osago','','2026-09-04','import','2026-01-01','')""", (mid,))
    sign_in(clerk, url, "registrar", password)
    clerk.wait_for_url(url + "/fleet", timeout=12000)
    for page in pages:
        page.set_default_timeout(10000)
    button = clerk.get_by_role("button", name="Грейдер", exact=False)
    expect(button).to_be_visible(timeout=10000)
    expect(clerk.get_by_role("button", name="Зарплата", exact=True)).not_to_be_visible()
    expect(clerk.get_by_role("button", name="Диспетчерская", exact=True)).not_to_be_visible()
    clerk.get_by_role("button", name="Добавить машину").click()
    clerk.get_by_label("Марка и модель").fill("Трактор")
    clerk.get_by_label("Бортовой номер").fill("005")
    clerk.get_by_label("Рабочее название").fill("Синий")
    clerk.get_by_role("button", name="Сохранить", exact=True).click()
    expect(clerk.get_by_role("button", name="Трактор · борт 005")).to_be_visible()
    clerk.get_by_label("Техника или номер").fill("синий")
    expect(button).not_to_be_visible()
    clerk.get_by_label("Техника или номер").fill("")
    button.click()
    clerk.get_by_role("button", name="Изменить карточку").click()
    clerk.get_by_label("Рабочее название").fill("Северный")
    clerk.get_by_role("button", name="Сохранить", exact=True).click()
    expect(clerk.get_by_role("dialog").get_by_text("Северный", exact=True)).to_be_visible()
    assert store.detail(token, mid)["name"] == "Грейдер · гос. 1234 ХХ 54"
    clerk.get_by_role("button", name="Изменить", exact=True).last.click()
    expect(clerk.get_by_label("Начало действия полиса (необязательно)")).to_have_value("")
    clerk.get_by_label("Полис действует по", exact=True).fill("2027-09-04")
    clerk.get_by_role("button", name="Сохранить", exact=True).click()
    expect(clerk.get_by_text("По 04.09.2027", exact=True)).to_be_visible()
    record = store.detail(token, mid)
    assert record["osago"] == "2027-09-04" and not record["osago_date"]
    assert record["entries"][-1]["author"] == "registrar"
    clerk.get_by_role("button", name="Новая запись").click()
    clerk.get_by_label("На кого зарегистрирована", exact=True).fill("Владелец Альфа")
    clerk.get_by_label("Серия и номер документа", exact=True).fill("СТС 456")
    clerk.get_by_role("button", name="Сохранить и приложить скан").click()
    data = b"%PDF-1.6\nscan"
    clerk.locator('input[type="file"]').set_input_files(
        {"name": "scan.pdf", "mimeType": "application/pdf", "buffer": data})
    download = clerk.get_by_role("button", name="Скачать скан")
    with clerk.expect_download() as downloaded:
        download.click()
    assert downloaded.value.path().read_bytes() == data
    assert store.detail(token, mid)["registered_to"] == "Владелец Альфа"
    clerk.get_by_role("tab", name="История").click()
    expect(clerk.get_by_text("Испытатель", exact=False)).to_be_visible()
    clerk.get_by_role("button", name="Проверить продажу").click()
    expect(clerk.get_by_text("Запрет регистрационных действий", exact=True)).to_be_visible()
    clerk.get_by_role("button", name="Отмена").click()
    sign_in(dispatcher, url, "operator", password)
    dispatcher.get_by_role("button", name="Техника", exact=True).filter(visible=True).click()
    expect(dispatcher.get_by_text("Просрочено", exact=True)).to_be_visible()
    expect(dispatcher.get_by_text("На учёте", exact=True)).to_be_visible()
    for secret in ("Владелец Альфа", "Испытатель", "СТС 456", "scan.pdf"):
        assert secret not in dispatcher.content()
    expect(dispatcher.get_by_role("button", name="Грейдер", exact=False)).to_have_count(0)
    expect(dispatcher.get_by_role("button", name="Добавить машину")).to_have_count(0)
    dispatcher.get_by_label("Техника или номер").fill("северный")
    expect(dispatcher.get_by_text("Синий", exact=True)).not_to_be_visible()
    expect(dispatcher.get_by_text("На учёте", exact=True)).to_be_visible()
    dispatcher.get_by_label("Техника или номер").fill("9999")
    expect(dispatcher.get_by_text("Нет техники по этому отбору")).to_be_visible()
    dispatcher.get_by_label("Техника или номер").fill("1234ХХ")
    expect(dispatcher.get_by_text("На учёте", exact=True)).to_be_visible()
    dispatcher.set_viewport_size({"width": 390, "height": 844})
    expect(dispatcher.locator(".fleet-key")).to_have_count(4)
    expect(dispatcher.locator(".fleet-key").first).to_be_visible()
    dispatcher.evaluate("document.fonts.ready")
    dispatcher.evaluate("""Promise.all(document.getAnimations().filter(a =>
        a.effect.getTiming().iterations === 1).map(a => a.finished.catch(() => {})))""")
    expect(dispatcher.get_by_text("Просрочено", exact=True)).to_be_visible()
    assert dispatcher.evaluate("document.documentElement.scrollWidth <= innerWidth + 2")
    assert dispatcher.locator(".rag-fleet .q-table__middle").evaluate("el => el.scrollWidth <= el.clientWidth + 2")
    assert dispatcher.locator(".fleet-key").evaluate_all("""labels => labels.length === 4 && labels.every(
        el => el.getBoundingClientRect().height > 0 &&
        el.getBoundingClientRect().bottom <= el.nextElementSibling.getBoundingClientRect().top + 1)""")
    dispatcher.screenshot(path=tmp_path / "dispatcher-phone.png")
    clerk.screenshot(path=tmp_path / "fleet-desk.png")
    clerk.get_by_role("tab", name="Сканы").click()
    assert auth.set_employee_org_roles(admin_username=ADMIN, username="registrar",
                                       organization_id="north", roles=["user"])["ok"]
    download.click()
    expect(clerk.get_by_text("Нет доступа к оформлению техники этой организации")).to_be_visible()
