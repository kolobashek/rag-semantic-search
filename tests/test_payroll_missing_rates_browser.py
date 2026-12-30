"""Trace a missing component to the right shift without touching a namesake's pay."""

import re
from pathlib import Path

from test_employee_access_browser import ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_work_shifts_browser import TRUCK, TRUCK_DOC

from rag_catalog.core.shift_payroll import MonthlyPayroll
from rag_catalog.core.work_shifts import WorkShiftJournal


def test_missing_transfer_from_preliminary_payroll(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    assert auth.admin_create_user(username="pay-manager", password=password, roles=["dispatcher"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_delegate("pay-manager", organization_id="north", enabled=True)
    token = auth.create_session(username="pay-manager")
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    payroll = MonthlyPayroll(journal)
    name = "Соколов Андрей Олегович"
    truck = journal.save_reference(token, "equipment", "Самосвал", organization_id="north",
                                   registration_number="А 123 ВС 42", **TRUCK)
    site = "Северный карьер"
    journal.save_reference(token, "workplace", site, organization_id="north")
    payroll.save_time_rate(token, "north", code="work", target="pay", unit="hour", price=640,
                           since="2026-11-01", equipment=truck, workplace=site)

    def driver():
        return journal.save_employee(token, organization_id="north", offline=True, create=True,
                                     display_name=name, categories=["truck"], licences=TRUCK_DOC,
                                     driver_group="north:truck", driver_group_since="2026-11-01")

    def shift(employee, day, approved=True):
        row = journal.save(token, dict(organization_id="north", organization=ORG, work_date=f"2026-11-{day}",
                                       shift_number=2, employee=employee, equipment=truck, workplace=site,
                                       waybill_number=f"10{day}", hours=11, extra_minutes={"transfer": 90}))
        if approved:
            journal.transition(token, row["id"], row["revision"], "approved")
        return row["id"]

    target, other = driver(), driver()
    shift(other, 26)
    shift_id = shift(target, 27)
    shift(target, 28, approved=False)
    sign_in(page, url, "pay-manager", password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.payroll"]').click()
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Расчётный месяц", exact=True).fill("2026-11")
    view.get_by_role("tab", name="Предварительный расчёт", exact=True).click()
    rows = view.get_by_role("row").filter(has_text=name)
    expect(rows).to_have_count(2)
    row = rows.filter(has_text="27.11.2026")
    reason = row.get_by_role("button").filter(has_text="Нет тарифа")
    expect(reason).to_be_visible()
    expect(row).to_contain_text("Перегон")
    expect(row).to_contain_text(re.compile("смена 2", re.I))
    reason.click()
    dialog = page.get_by_role("dialog").filter(has_text="Почему не рассчитано")
    for label in (name, f"№{shift_id}", "Перегон", "27.11.2026", "1 ч 30 мин", "1027", site):
        expect(dialog).to_contain_text(label)
    for label in ("26.11.2026", "28.11.2026"):
        expect(dialog).not_to_contain_text(label)
    page.set_viewport_size({"width": 390, "height": 844})
    card = dialog.locator(".q-card").first
    expect(card).to_be_visible()
    assert card.evaluate("e => e.scrollWidth <= e.clientWidth + 1 && e.getBoundingClientRect().right <= innerWidth")
    dialog.get_by_role("button", name="Закрыть", exact=True).click()
    expect(dialog).to_be_hidden()
    page.set_viewport_size({"width": 1280, "height": 800})

    view.get_by_role("switch", name="По должностям", exact=True).click()
    expect(view.locator(".rag-list-group:visible")).to_have_count(1)
    reason.click()
    dialog.get_by_role("button", name="Создать тариф", exact=True).click()
    tariff = page.get_by_role("dialog").filter(has_text="Новый тариф")
    expect(tariff.locator(".q-select").filter(has_text="Вид времени")).to_contain_text("Перегон")
    expect(tariff.locator(".q-select").filter(has_text="Для кого")).to_contain_text("Сотрудник")
    expect(tariff.get_by_label("Действует с", exact=True)).to_have_value("2026-11-27")
    expect(tariff.get_by_label("Только для техники", exact=True)).to_have_value(truck)
    expect(tariff.get_by_label("Только для объекта", exact=True)).to_have_value(site)
    expect(tariff.get_by_label("Ставка, ₽ за единицу", exact=True)).to_have_value("")
    tariff.get_by_role("button", name="Отмена", exact=True).click()
    expect(tariff).to_be_hidden()
    reason.click()
    dialog.get_by_role("button", name="Указать ставку", exact=True).click()
    editor = page.get_by_role("dialog").filter(has_text="Ставка за час")
    expect(editor).to_contain_text("Перегон")
    editor.get_by_label("Ставка за час, ₽", exact=True).fill("400")
    editor.get_by_role("button", name="Сохранить", exact=True).click()
    expect(rows.filter(has_text="7640.00")).to_have_count(1)
    expect(rows.filter(has_text="Нет тарифа")).to_have_count(1)
    expect(rows.filter(has_text="26.11.2026")).to_have_count(1)
    sheet = payroll.sheet(token, "north", "2026-11")
    assert sheet["people"][target]["due"] == (11 * 640 + 400 * 90 // 60) * 100
    assert sheet["people"][other]["due"] is None
    manual, = [line for line in sheet["hourly"] if line["manual"]]
    assert (manual["shift_id"], manual["component"], manual["price"]) == (shift_id, "transfer", 40000)
