"""Download the filtered shift journal through the NiceGUI export menu."""

import csv
from datetime import date
from io import BytesIO, StringIO
from pathlib import Path
from zipfile import ZipFile

from openpyxl import load_workbook
from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.extractors.files import _resolve_soffice
from rag_catalog.core.work_shifts import WorkShiftJournal


def test_download_filtered_shift_journal_in_all_formats(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for i, workplace in enumerate(("Мост", "Карьер"), 1):
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                                 shift_number=i, equipment=f"Самосвал {i}", workplace=workplace,
                                 hours=8, waybill_number=f"EXPORT-{i}"))

    sign_in(page, url, ADMIN, password)
    rows = page.locator(".rag-shift-journal tbody").get_by_role("row")
    expect(rows).to_have_count(2)
    page.get_by_role("button", name="Фильтр: Объект", exact=True).click()
    page.locator(".rag-column-filter").get_by_label("Объект", exact=True).fill("Мост")
    page.get_by_role("option", name="Мост", exact=True).click()
    expect(rows).to_have_count(1)
    expect(rows).to_contain_text("EXPORT-1")

    page.get_by_role("button", name="Документы", exact=True).click()
    export = page.get_by_role("button", name="Выгрузить", exact=True)
    menu = page.locator(".q-menu").filter(has=page.get_by_text("CSV", exact=True))
    formats = {"CSV": ".csv", "XLS": ".xls", "XLSX": ".xlsx", "Word (DOCX)": ".docx",
               "Текст (TXT)": ".txt", "PDF": ".pdf"}
    export.click()
    for title in formats:
        expect(menu.get_by_text(title, exact=True)).to_be_visible()

    soffice = _resolve_soffice()
    downloads = {}
    for title, extension in formats.items():
        if extension in (".pdf", ".xls") and not soffice:
            continue
        if downloads:
            expect(export).to_be_hidden()
            page.get_by_role("button", name="Документы", exact=True).click()
            export.click()
        with page.expect_download(timeout=90_000) as event:
            menu.get_by_text(title, exact=True).click()
        file = event.value
        assert Path(file.suggested_filename).suffix.lower() == extension
        downloads[extension] = file.path().read_bytes()
        expect(menu).to_be_hidden()

    records = csv.DictReader(StringIO(downloads[".csv"].decode("utf-8-sig")), delimiter=";")
    assert [(row["Объект"], row["Путевой лист"]) for row in records] == [("Мост", "EXPORT-1")]
    workbook = load_workbook(BytesIO(downloads[".xlsx"]), data_only=True)
    exported = [row for row in workbook.active.values if any(str(v).startswith("EXPORT-") for v in row)]
    assert len(exported) == 1 and "Мост" in exported[0] and "EXPORT-1" in exported[0]
    with ZipFile(BytesIO(downloads[".docx"])) as document:
        xml = document.read("word/document.xml")
        assert b"EXPORT-1" in xml and b"EXPORT-2" not in xml
    assert b"EXPORT-1" in downloads[".txt"] and b"EXPORT-2" not in downloads[".txt"]
    if soffice:
        assert downloads[".xls"].startswith(bytes.fromhex("D0CF11E0A1B11AE1"))
        assert downloads[".pdf"].startswith(b"%PDF-")
