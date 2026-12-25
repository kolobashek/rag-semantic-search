"""Rental action against an isolated office and a browser, including an old HR warning."""

from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_attach_an_imported_crew_from_journal(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    page.set_default_timeout(9000)
    j = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    t = auth.create_session(username=ADMIN)
    j.save_reference(t, "equipment", "Самосвал", organization_id="north",
                     equipment_category="truck", licence_kind="road", licence_mark="C")
    person = j.save_employee(t, organization_id="north", offline=True, create=True, display_name="Водитель ИП",
                             categories=["truck"], licences={"road": dict(marks=["C"], since="2001-01-01",
                                                                         until="2090-01-01")})
    data = dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                equipment="Самосвал", employee=person, hours=11, workplace="Разрез")
    rows = [j.save(t, dict(data, shift_number=n, waybill_number=str(n))) for n in (1, 2)]
    j.save_reference(t, "organization", ORG, organization_id="north")
    j.save_reference(t, "organization", "ИП", organization_id="north")
    provider = next(r["id"] for r in j.references(t) if r["name"] == "ИП")
    j.save_employment(t, organization_id="north", employee=person, employer_id=provider, hired_on="2020-01-01")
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
    expect(page.get_by_text("Аренда", exact=True)).to_have_count(2)
    expect(page.get_by_text("Кадры", exact=True)).to_have_count(0)
    for row in rows:
        updated = j.get(t, row["id"])
        assert updated["status"] == "draft" and updated["crew_rental_id"] and updated["employee"] == person
