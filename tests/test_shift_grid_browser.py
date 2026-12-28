"""Exercise spreadsheet entry through NiceGUI against an isolated office."""

from pathlib import Path

from test_employee_access_browser import ADMIN, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_grid_series_and_save(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    page.set_viewport_size({"width": 1440, "height": 840})
    page.set_default_timeout(7000)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    journal.save_employee(token, organization_id="north", offline=True, create=True, display_name="Петров Иван",
                          categories=["truck"], licences={"road": {"marks": ["C"], "since": "2022-01-01",
                                                                  "until": "2030-01-01"}})
    journal.save_reference(token, "equipment", "Самосвал", organization_id="north", registration_number="123",
                           equipment_category="truck", licence_kind="road", licence_mark="C", working_name="Синий")
    journal.save_reference(token, "workplace", "Карьер", organization_id="north")
    journal.save_reference(token, "partner", "Заказчик", organization_id="north")
    errors = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    page.on("console", lambda msg: errors.append(msg.text) if msg.type == "error"
            and msg.location["url"].startswith(url) else None)
    sign_in(page, url, ADMIN, password)

    def button(name):
        return page.get_by_role("button", name=name, exact=True)

    def cell(i, j):
        return page.locator(f'[data-cell="{i}-{j}"]')

    button("Табличный ввод").click()
    try:
        cell(0, 0).wait_for()
    except Exception:
        print(errors[:3])
        raise
    assert page.locator(".sg-scroll tbody tr").count() == 20
    count = page.get_by_label("Количество строк")
    expect(count).to_have_attribute("max", "200")
    expect(page.locator(".sg-count")).to_contain_text("из 200")
    count.fill("200")
    count.press("Enter")
    expect(page.locator(".sg-scroll tbody tr")).to_have_count(200)
    count.fill("201")
    count.press("Enter")
    expect(count).to_have_value("200")
    expect(page.get_by_text("Количество строк: от 1 до 200", exact=True)).to_be_visible()
    count.fill("20")
    count.press("Enter")
    expect(page.locator(".sg-scroll tbody tr")).to_have_count(20)
    cell(0, 6).fill("синий")
    cell(0, 6).press("Tab")
    expect(cell(0, 6)).to_have_value("Самосвал · гос. 123")
    button("Заполнить: Техника / госномер").click()
    page.get_by_role("dialog").last.locator("input").fill("Синий")
    page.get_by_role("option", name="Синий · Самосвал · гос. 123").click()
    button("Заполнить: 20").click()
    expect(cell(19, 6)).to_have_value("Самосвал · гос. 123")
    page.get_by_label("Количество строк").fill("30")
    page.get_by_label("Количество строк").press("Enter")
    assert page.locator(".sg-scroll tbody tr").count() == 30
    scroll = page.locator(".sg-scroll")
    scroll.evaluate("el => {el.scrollTop = el.scrollHeight; el.scrollLeft = el.scrollWidth}")
    assert scroll.evaluate("""el => {
        const corner=el.querySelector('th').getBoundingClientRect(), box=el.getBoundingClientRect();
        return el.scrollTop > 0 && el.scrollLeft > 0 &&
            Math.abs(corner.top - box.top)<3 && Math.abs(corner.left-box.left)<3 &&
            Math.abs(el.querySelector('thead th:last-child').getBoundingClientRect().top-box.top)<3;
    }""")
    scroll.evaluate("el => {el.scrollTop=0; el.scrollLeft=0}")
    button("Заполнить: Работа, ч").click()
    page.get_by_role("dialog").last.locator("input").fill("8")
    button("Заполнить: 30").click()
    assert cell(0, 4).input_value() == "8" and cell(29, 4).input_value() == "8"
    button("Отменить: Работа, ч").click()
    assert cell(0, 4).input_value() == "" and cell(29, 4).input_value() == ""
    for pos in (1, 3):
        page.get_by_label(f"Выбрать строку {pos}", exact=True).check()
    button("Заполнить: Фактически отработал").click()
    page.get_by_role("dialog").last.locator("input").fill("Петров")
    page.get_by_role("option", name="Петров Иван").click()
    button("Заполнить: 2").click()
    assert [cell(i, 3).input_value() for i in range(3)] == ["Петров Иван", "", "Петров Иван"]
    button("Отменить: Фактически отработал").click()
    button("Снять выделение: 2").click()
    cell(0, 0).fill("31.12.2026")
    cell(0, 0).press("Tab")
    assert cell(1, 0).input_value() == ""
    button("Заполнить ниже").click()
    assert cell(1, 0).input_value() == "31.12.2026" and cell(1, 1).input_value() == "2"
    assert cell(2, 0).input_value() == "01.01.2027" and cell(2, 1).input_value() == "1"
    cell(2, 1).fill("2")
    cell(2, 1).press("Tab")
    button("Оставить как есть").click()
    assert cell(3, 0).input_value() == "01.01.2027"
    button("Продолжить даты от строки 3").click()
    button("Заполнить ниже").click()
    assert cell(3, 0).input_value() == "02.01.2027" and cell(3, 1).input_value() == "1"
    button("Отменить: даты и смены").click()
    assert cell(3, 0).input_value() == "01.01.2027" and cell(2, 1).input_value() == "2"
    cell(0, 2).evaluate("""(el,text) => {
        const d = new DataTransfer();
        d.setData('text/plain', text);
        el.dispatchEvent(new ClipboardEvent('paste',{clipboardData:d, bubbles:true, cancelable:true}));
    }""", "009\tПетров Иван\t7,5\t0:30\r\n010\tПетров Иван\t27\t0\r\n")
    assert cell(1, 2).input_value() == "010"
    cell(0, 10).fill("100,5")
    assert cell(0, 11).input_value() == "7,5"
    assert cell(0, 12).input_value() == "108"
    assert cell(1, 10).input_value() == "108"
    cell(0, 12).fill("107")
    assert cell(0, 11).input_value() == "6,5"
    assert cell(1, 10).input_value() == "107"
    page.screenshot(path=str(tmp_path / "table.png"))
    button("Сохранить черновики: 2").click()
    page.get_by_text("Не сохранено. Строка 2:", exact=False).wait_for()
    with journal._connection() as conn:
        assert not conn.execute("SELECT COUNT(*) FROM shifts").fetchone()[0]
    page.reload()
    button("Продолжить").click()
    expect(cell(1, 4)).to_have_value("27")
    expect(cell(0, 12)).to_have_value("107")
    assert page.locator(".sg-scroll tbody tr").count() == 30
    cell(1, 4).fill("10,83")
    expect(page.get_by_text("10,83 → 10:50 (ч:мин)", exact=True)).to_be_visible()
    expect(page.locator(".sg-bottom")).to_contain_text("18:20")
    expect(cell(1, 12)).to_have_value("117,8333")
    cell(1, 4).fill("11")
    assert cell(1, 12).input_value() == "118"
    button("Сохранить черновики: 2").click()
    page.get_by_text("Сохранено черновиков: 2").wait_for()
    assert not page.evaluate("Object.keys(localStorage).some(k => k.startsWith('waybill-grid:'))")
    with journal._connection() as conn:
        assert [tuple(r) for r in conn.execute(
            "SELECT meter_start,meter_hours,meter_end FROM shifts ORDER BY id"
        )] == [("100.5","6.5","107"), ("107","11","118")]
        assert [tuple(r) for r in conn.execute(
            "SELECT shift_number,waybill_number,status,work_minutes,repair_minutes FROM shifts ORDER BY id"
        )] == [(1, "009", "draft", 450, 30), (2, "010", "draft", 660, 0)]
    button("Табличный ввод").click()
    cell(0, 0).fill("01.01.2027")
    cell(0, 4).fill("9")
    expect(cell(0, 10)).to_have_value("118")
    expect(cell(0, 12)).to_have_value("127")
    page.set_viewport_size({"width": 390, "height": 844})
    button("Моточасы").click()
    page.screenshot(path=str(tmp_path / "mobile.png"))
    assert page.locator(".rag-grid").evaluate("el => el.scrollWidth <= el.clientWidth + 1")
    assert cell(0, 10).bounding_box()["x"] >= 64
    assert cell(0, 12).evaluate("el => el.getBoundingClientRect().right <= innerWidth")
    page.set_viewport_size({"width": 1440, "height": 840})
    cell(0, 0).fill("28.02.2028")
    cell(0, 0).press("Tab")
    page.get_by_label("Смен в сутки").select_option("3")
    button("Заполнить ниже").click()
    assert cell(2, 1).input_value() == "3" and cell(3, 0).input_value() == "29.02.2028"
    button("Продолжить даты от строки 1").click()
    page.get_by_label("Смен в сутки").select_option("1")
    button("Заполнить ниже").click()
    assert cell(2, 1).input_value() == "1" and cell(2, 0).input_value() == "01.03.2028"
    button("Закрыть таблицу").click()
    page.get_by_role("dialog").last.get_by_role("button", name="Удалить локальную копию").click()
    page.locator(".rag-grid").wait_for(state="hidden")
    dates = page.locator('.rag-shift-view input[type="date"]')
    dates.nth(0).fill("2026-12-31")
    dates.nth(1).fill("2026-12-31")
    button("Показать смены").click()
    for number in ("009", "010"):
        page.locator("tr").filter(has=button("Открыть путевой лист " + number)).get_by_role("checkbox").click()
    page.get_by_role("button", name="Другие действия с выбранными сменами", exact=True).click()
    button("Изменить таблицей").click()
    expect(cell(0, 2)).to_have_value("009")
    expect(cell(1, 2)).to_have_value("010")
    cell(1, 4).fill("10")
    page.reload()
    button("Продолжить").click()
    expect(cell(1, 4)).to_have_value("10")
    expect(cell(1, 12)).to_have_value("117")
    button("Сохранить черновики: 1").click()
    page.get_by_text("Сохранено черновиков: 1", exact=True).wait_for()
    assert journal.get(token, 1)["revision"] == 1
    assert journal.get(token, 2)["meter_end"] == "117"
    assert not errors


def test_grid_keeps_offline_input_and_separate_copies(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    sign_in(page, url, ADMIN, password)
    def button(name):
        return page.get_by_role("button", name=name, exact=True)

    number = page.locator('[data-cell="0-2"]')
    button("Табличный ввод").click()
    number.wait_for()
    page.context.set_offline(True)
    try:
        number.fill("001-неполный")
        expect(page.get_by_text("Сохранено в браузере", exact=True)).to_be_visible()
    finally:
        page.context.set_offline(False)
    page.evaluate("""() => {
        const key = Object.keys(localStorage).find(k => k.startsWith('waybill-grid:'));
        const value = JSON.parse(localStorage.getItem(key));
        localStorage.setItem('waybill-grid:v1:another-user:1', JSON.stringify(value));
        localStorage.setItem(key + '-other-org', JSON.stringify({...value, org:'another-org'}));
    }""")
    page.reload()
    expect(button("Продолжить")).to_have_count(1)
    with page.expect_download() as downloaded:
        button("Скачать таблицу").click()
    downloaded.value.save_as(tmp_path / "copy.tsv")
    assert "001-неполный" in (tmp_path / "copy.tsv").read_text("utf-8-sig")
    button("Продолжить").click()
    expect(number).to_have_value("001-неполный")
    button("Закрыть таблицу").click()
    button("Оставить в браузере").click()
    button("Табличный ввод").click()
    number.fill("Вторая")
    page.reload()
    expect(button("Продолжить")).to_have_count(2)
    button("Продолжить").first.click()
    expect(number).to_have_value("Вторая")
    page.evaluate("""() => {Storage.prototype.setItem = () => { throw new Error('full'); };}""")
    number.fill("Третья")
    expect(page.get_by_text("Нет локальной копии последних правок.", exact=False)).to_be_visible()
    expect(number).to_have_value("Третья")
