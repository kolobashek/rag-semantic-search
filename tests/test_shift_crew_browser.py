"""Rental action against an isolated office and a browser, including an old HR warning."""

from datetime import date
from pathlib import Path

import pytest
from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture(scope="module")
def imported(office):
    _, _, auth, _ = office
    j = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    t = auth.create_session(username=ADMIN)
    # Both cases start with imported shifts from before employer rosters were set up.
    cases = []
    for model, driver, prefix in (("Самосвал", "Водитель ИП", ""), ("Грузовик", "Водитель аренды", "АР-")):
        j.save_reference(t, "equipment", model, organization_id="north",
                         equipment_category="truck", licence_kind="road", licence_mark="C")
        person = j.save_employee(t, organization_id="north", offline=True, create=True, display_name=driver,
                                 categories=["truck"], licences={"road": dict(marks=["C"], since="2001-01-01",
                                                                             until="2090-01-01")})
        data = dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                    equipment=model, employee=person, hours=11, workplace="Разрез")
        cases.append([j.save(t, dict(data, shift_number=n, waybill_number=f"{prefix}{n}")) for n in (1, 2)])
    for name in (ORG, "ИП"):
        j.save_reference(t, "organization", name, organization_id="north")
    provider = next(r["id"] for r in j.references(t) if r["name"] == "ИП")
    for first, _ in cases:
        j.save_employment(t, organization_id="north", employee=first["employee"], employer_id=provider,
                          hired_on="2020-01-01")
    return j, t, provider, cases


def test_attach_an_imported_crew_from_journal(office, pages, imported):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    page.set_default_timeout(9000)
    j, t, _, (rows, _) = imported
    person = rows[0]["employee"]
    with j._connection() as conn:
        for row in rows:
            conn.execute("""INSERT INTO shift_comments(organization_id,kind,target,author,author_name,body,created_at)
                VALUES('north','shift',?,'import:test','Импорт','Кадры: проверить','2026-01-01')""", (str(row["id"]),))
    sign_in(page, url, ADMIN, password)
    expect(page.get_by_text("Кадры", exact=True)).to_have_count(2)
    for n in (1, 2):
        link = page.get_by_role("button", name=f"Открыть путевой лист {n}", exact=True)
        page.locator("tr").filter(has=link).get_by_role("checkbox").click()
    page.get_by_role("button", name="Привязать аренду", exact=True).click()
    dialog = page.get_by_role("dialog").last
    expect(dialog.get_by_text("Аренда с экипажем · смен: 2")).to_be_visible()
    dialog.get_by_role("button", name="Привязать", exact=True).click()
    expect(page.locator("tr").filter(has_text="Самосвал").get_by_text("Аренда", exact=True)).to_have_count(2)
    expect(page.get_by_text("Кадры", exact=True)).to_have_count(0)
    for row in rows:
        updated = j.get(t, row["id"])
        assert updated["status"] == "draft" and updated["crew_rental_id"] and updated["employee"] == person


def test_submitted_rental_guides_user_through_two_confirmations(office, pages, imported):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    page.set_default_timeout(9000)
    j, t, provider, (_, (first, second)) = imported
    j.bind_rental(t, [(first["id"], first["revision"])], provider)
    submitted = j.transition(t, second["id"], second["revision"], "submitted")
    sign_in(page, url, ADMIN, password)
    table = page.locator(".rag-shift-journal")
    other = table.locator("tr").filter(has_text="АР-1")
    row = table.locator("tr").filter(has_text="АР-2")
    check = row.get_by_role("button", name="Проверить аренду", exact=True)
    dialog = page.get_by_role("dialog").last

    def button(name):
        return dialog.get_by_role("button", name=name, exact=True)

    expect(row).to_contain_text("На проверке")
    other.get_by_role("checkbox").click()
    expect(other.get_by_role("checkbox")).to_be_checked()
    check.click()
    for label in ("Водитель аренды", "Грузовик", ORG, "ИП", "Подтверждение заблокировано"):
        expect(dialog).to_contain_text(label)
    button("В черновик").click()
    expect(dialog).to_contain_text("Вернуть в черновик?")
    expect(dialog).to_contain_text("АР-2")
    expect(dialog).not_to_contain_text("АР-1")
    assert j.get(t, second["id"]) == submitted
    button("Подтвердить").click()
    expect(row).to_contain_text("Черновик")
    check.click()
    button("Привязать аренду").click()
    expect(dialog).to_contain_text("Аренда с экипажем · смен: 1")
    assert not j.get(t, second["id"])["crew_rental_id"]
    button("Привязать").click()
    expect(row.get_by_text("Аренда", exact=True)).to_be_visible()
    expect(check).to_have_count(0)
    assert j.get(t, second["id"])["status"] == "draft"
    assert j.get(t, first["id"])["revision"] == first["revision"] + 1
