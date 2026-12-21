"""Exercise combined shift filters through the NiceGUI journal and a fresh page load."""

import re
from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, office as office, pages as pages, sign_in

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
    filters = page.get_by_text("Фильтры и действия", exact=True)
    norm = page.get_by_label("Норма, ч", exact=True)
    number = page.get_by_label("№ путевого листа", exact=True)
    expect(rows).to_have_count(7)
    filters.click()
    expect(norm).to_have_value(re.compile(r"11(?:\.0+)?"))
    for label, query, option, count in (
        ("Организация", "ТС", "ТСК", 6),
        ("Техника", "мосвал", "Самосвал 27", 5),
        ("Контрагент", "41", "Заказчик 41", 4),
    ):
        page.get_by_label(label, exact=True).fill(query)
        page.get_by_role("option", name=option, exact=True).click()
        expect(rows).to_have_count(count)
    number.fill("см-")
    number.press("Enter")
    expect(rows).to_have_count(3)

    def expect_hours(*hours):
        expect(rows).to_have_count(len(hours))
        for value in hours:
            expect(rows.filter(has_text=f"ПЛ-СМ-{value:02}")).to_have_count(1)

    for mode, hours in (("Полные", (11, 12)), ("Ровно по норме", (11,)),
                        ("Сверх нормы", (12,)), ("Неполные", (8,))):
        page.get_by_label("Рабочее время", exact=True).click()
        page.get_by_role("option", name=mode, exact=True).click()
        expect_hours(*hours)
    norm.fill("12")
    page.get_by_role("button", name="Применить фильтры", exact=True).click()
    expect_hours(8, 11)

    page.reload()
    expect_hours(8, 11)
    filters.click()
    expect(norm).to_have_value(re.compile(r"12(?:\.0+)?"))
    expect(number).to_have_value("см-")
    page.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    expect(rows).to_have_count(7)
    expect(norm).to_have_value(re.compile(r"11(?:\.0+)?"))
    expect(number).to_have_value("")
    page.reload()
    expect(rows).to_have_count(7)
