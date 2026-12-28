"""Exercise combined shift filters through the NiceGUI journal and a fresh page load."""

import re
from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_journal_filters_by_issuer_vehicle_partner_waybill_and_work_hours(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    today = date.today().isoformat()
    for issuer in ("ТСК", "Спецмаш"):
        journal.save_reference(token, "organization", issuer, organization_id="north")
    employers = {r["name"]: r["id"] for r in journal.references(token) if r["kind"] == "organization"}

    def shift(number, hours, *, issuer="ТСК", vehicle="Самосвал 27", partner="Заказчик 41"):
        employee = journal.save_employee(token, organization_id="north", create=True, offline=True,
                                         display_name=f"Водитель {number}", employer_id=employers[issuer],
                                         hire_date=today)
        journal.save(token, dict(organization_id="north", organization=issuer, employee=employee,
                                 work_date=today, shift_number=1, equipment=vehicle, workplace="Карьер",
                                 partner=partner, waybill_number=number, hours=hours))

    shift("ПЛ-СМ-08", 8)
    shift("ПЛ-СМ-11", 11)
    shift("ПЛ-СМ-12", 12)
    # Each extra shift would reappear if a single filter were lost on reload.
    shift("ПЛ-ДР-08", 8)
    shift("ПЛ-СМ-21", 8, issuer="Спецмаш")
    shift("ПЛ-СМ-22", 8, vehicle="Автокран 18")
    shift("ПЛ-СМ-23", 8, partner="Заказчик 52")

    sign_in(page, url, ADMIN, password)
    rows = page.locator(".rag-shift-journal tbody").get_by_role("row")
    popup = page.locator(".rag-column-filter:visible")
    norm = popup.get_by_label("Норма, ч", exact=True)
    number = popup.get_by_label("№ путевого листа", exact=True)
    apply = popup.get_by_role("button", name="Применить", exact=True)
    reset = page.get_by_role("button", name="Сбросить фильтры", exact=True)

    def open_filter(label):
        expect(popup).to_be_hidden()
        page.get_by_role("button", name="Фильтр: " + label, exact=True).click()
        expect(popup).to_be_visible()

    expect(rows).to_have_count(7)
    expect(reset).to_be_hidden()
    for label, query, option, count in (
        ("Организация", "ТС", "ТСК", 6),
        ("Техника", "мосвал", "Самосвал 27", 5),
        ("Контрагент", "41", "Заказчик 41", 4),
    ):
        open_filter(label)
        popup.get_by_label(label, exact=True).fill(query)
        page.get_by_role("option", name=option, exact=True).click()
        expect(rows).to_have_count(count)
    open_filter("Путевой лист")
    number.fill("см-")
    number.press("Enter")
    expect(rows).to_have_count(3)

    def expect_hours(*hours):
        expect(rows).to_have_count(len(hours))
        for value in hours:
            expect(rows.filter(has_text=f"ПЛ-СМ-{value:02}")).to_have_count(1)

    for mode, hours in (("Полные", (11, 12)), ("Ровно по норме", (11,)),
                        ("Сверх нормы", (12,)), ("Неполные", (8,))):
        open_filter("Работа, ч")
        expect(norm).to_have_value(re.compile(r"11(?:\.0+)?"))
        popup.get_by_label("Рабочее время", exact=True).click()
        page.get_by_role("option", name=mode, exact=True).click()
        apply.click()
        expect_hours(*hours)
    open_filter("Работа, ч")
    norm.fill("12")
    apply.click()
    expect_hours(8, 11)

    page.reload()
    expect_hours(8, 11)
    open_filter("Работа, ч")
    expect(norm).to_have_value(re.compile(r"12(?:\.0+)?"))
    apply.click()
    open_filter("Путевой лист")
    expect(number).to_have_value("см-")
    number.press("Escape")
    expect(popup).to_be_hidden()
    reset.click()
    expect(rows).to_have_count(7)
    expect(reset).to_be_hidden()
    open_filter("Работа, ч")
    expect(norm).to_have_value(re.compile(r"11(?:\.0+)?"))
    apply.click()
    open_filter("Путевой лист")
    expect(number).to_have_value("")
    page.reload()
    expect(rows).to_have_count(7)
    open_filter("Дата")
    popup.get_by_label("С", exact=True).fill(today)
    popup.get_by_label("По", exact=True).fill(today)
    apply.click()
    expect(popup).to_be_hidden()
    expect(page.get_by_label("С", exact=True)).to_have_value(today)
    open_filter("Смена")
    popup.get_by_role("option", name="Смена 1", exact=True).click()
    expect(page.get_by_role("button", name="Фильтр: Смена", exact=True)).to_have_attribute("aria-pressed", "true")
    open_filter("Работа, ч")
    popup.get_by_label("Рабочее время", exact=True).click()
    page.get_by_role("option", name="Диапазон", exact=True).click()
    popup.get_by_label("От", exact=True).fill("12:30")
    popup.get_by_label("До", exact=True).fill("11")
    apply.click()
    expect(popup).to_contain_text("Проверьте границы")
    popup.get_by_label("От", exact=True).fill("8,5")
    apply.click()
    expect_hours(11)
    page.reload()
    expect_hours(11)
    open_filter("Работа, ч")
    expect(popup.get_by_label("От", exact=True)).to_have_value("8:30")
    popup.get_by_role("button", name="Сбросить", exact=True).click()
    expect(rows).to_have_count(7)
    expect(page.get_by_role("button", name="Фильтр: Смена", exact=True)).to_have_attribute("aria-pressed", "true")
    reset.click()
    expect(reset).to_be_hidden()


def test_review_and_waybill_filters_keep_status_and_other_columns(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    today = date.today().isoformat()
    issuer = "Филиал проверки"
    journal.save_reference(token, "organization", issuer, organization_id="north")
    employer = next(r["id"] for r in journal.references(token) if r["name"] == issuer)
    for i, marker in enumerate(("Проверить", "Кадры", "", "Проверить")):
        employee = journal.save_employee(token, organization_id="north", create=True, offline=True,
                                         display_name=f"Работник проверки {i}", employer_id=employer, hire_date=today)
        row = journal.save(token, dict(organization_id="north", organization=issuer, employee=employee,
                           work_date=today, shift_number=1, equipment=f"Машина {i}", workplace="Площадка проверки",
                           waybill_number=f"TEST-{i}" if i else "", hours=8, repair_hours=i, breaks=0.5,
                           extra_minutes={"duty": 15}, trip_count=1,
                           cargo=[dict(number="1", kg=35000, unloaded_kg=34000)]))
        if marker:
            with journal._connection() as conn:
                conn.execute("""INSERT INTO shift_comments(organization_id,kind,target,author,author_name,created_at,body)
                             VALUES ('north','shift',?,'import:test','Импорт',?,?)""",
                             (str(row["id"]), today, marker + ": скрытая заметка"))
        if i == 3:
            journal.transition(token, row["id"], 1, "submitted")

    sign_in(page, url, ADMIN, password)
    popup = page.locator(".rag-column-filter:visible")
    rows = page.locator(".rag-shift-journal tbody").get_by_role("row").filter(has_text=issuer)
    apply = popup.get_by_role("button", name="Применить", exact=True)

    def open_filter(field):
        expect(popup).to_be_hidden()
        page.get_by_role("button", name="Фильтр: " + field, exact=True).click()
        expect(popup).to_be_visible()

    def pick(option, count):
        open_filter("Статус")
        popup.get_by_role("option", name=option, exact=True).click()
        expect(rows).to_have_count(count)

    expect(rows).to_have_count(4)
    pick("Черновик", 3)
    pick("С замечаниями", 2)
    page.reload()
    expect(rows).to_have_count(2)
    open_filter("Статус")
    for value in ("Черновик", "С замечаниями"):
        expect(popup.get_by_role("option", name=value, exact=True)).to_have_attribute("aria-selected", "true")
    popup.screenshot(path=str(tmp_path / "reviews.png"))
    overflow = popup.evaluate("el => [el.scrollWidth - el.clientWidth, el.scrollHeight - el.clientHeight]")
    assert max(overflow) <= 1, overflow
    popup.get_by_role("button", name="Закрыть фильтр").click()
    page.set_viewport_size({"width": 390, "height": 844})
    page.get_by_role("button", name="Полная таблица", exact=True).click()
    open_filter("Статус")
    popup.screenshot(path=str(tmp_path / "reviews-mobile.png"))
    assert popup.evaluate("el => el.scrollWidth <= el.clientWidth")
    popup.get_by_role("option", name="Без замечаний", exact=True).click()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("TEST-2")
    page.set_viewport_size({"width": 1280, "height": 720})
    pick("Кадры", 1)
    expect(rows).to_contain_text("TEST-1")
    pick("Любые", 3)
    pick("Проверить", 1)
    pick("Все статусы", 2)
    open_filter("Путевой лист")
    popup.get_by_text("Без номера", exact=True).click()
    apply.click()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("Машина 0")
    open_filter("Путевой лист")
    popup.get_by_text("С номером", exact=True).click()
    apply.click()
    expect(rows).to_contain_text("TEST-3")
    open_filter("Статус")
    popup.get_by_role("button", name="Сбросить", exact=True).click()
    expect(rows).to_have_count(3)
    for field, value in (("Ремонт, ч", "2:00"), ("Другие виды, ч:мин", "0:15"), ("Рейсы", "1"),
                         ("Груз, т", "35"), ("Выгрузка, т", "34"), ("Перерывы", "0:30")):
        open_filter(field)
        popup.get_by_label("От", exact=True).fill(value)
        apply.click()
        expect(page.get_by_role("button", name="Фильтр: " + field, exact=True)).to_have_attribute("aria-pressed", "true")
        expect(rows).to_have_count(2)
    open_filter("Пересечения")
    popup.get_by_role("option", name="Без пересечений", exact=True).click()
    expect(rows).to_have_count(2)
    page.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    expect(rows).to_have_count(4)
