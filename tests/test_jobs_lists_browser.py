"""History only. Seed the isolated office telemetry without launching any workers."""

import sqlite3
from pathlib import Path

from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_employee_access_browser import sign_in

from rag_catalog.core.telemetry_db import TelemetryDB


def test_jobs_filters_and_refresh_keep_current_page(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    db = TelemetryDB(str(Path(auth.db_path).parent / "telemetry.db"))
    with sqlite3.connect(db.db_path) as conn:
        conn.executemany(
            "INSERT INTO index_runs(run_id,ts_started,ts_finished,status) VALUES (?,?,?,'done')",
            [(f"sample-{n}", f"2026-11-{n:02d}T11:00:00Z", f"2026-11-{n:02d}T11:02:00Z") for n in range(1, 13)],
        )
        conn.execute("""INSERT INTO ocr_runs(ocr_run_id, ts_started, ts_updated, status, found_scanned, processed_pdfs)
                        VALUES ('sample-ocr','2026-11-13T10:00:00Z','2026-11-13T10:00:00Z','running',10,3)""")

    sign_in(page, url, "pilot-smoke-admin", password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.jobs"]').click()
    expect(page.locator(".rag-page-heading").get_by_text("Очередь задач")).to_be_visible()
    expect(page.get_by_text("Автообновление каждые 5 с.", exact=False)).to_be_visible()
    table = page.locator(".rag-list-table:visible")
    ocr = table.get_by_role("row").filter(has_text="OCR")
    expect(ocr).to_contain_text("30%")
    expect(ocr.get_by_role("progressbar")).to_be_visible()
    expect(ocr).to_contain_text("13.11.2026 10:00:00")
    page.set_viewport_size({"width": 390, "height": 844})
    expect(ocr.locator(".rag-job-zone")).to_be_visible()
    expect(ocr.get_by_role("progressbar")).to_be_visible()
    assert table.locator(".q-table__middle").evaluate("el => el.scrollWidth <= el.clientWidth + 2")
    page.set_viewport_size({"width": 1280, "height": 720})
    table.get_by_role("button", name="Фильтр: Прогресс, %", exact=True).click()
    page.get_by_role("option", name="30", exact=True).click()
    expect(table.locator("tbody tr")).to_have_count(1)
    table.get_by_role("button", name="Сбросить фильтры", exact=True).click()
    table.get_by_role("button", name="Фильтр: Статус", exact=True).click()
    done = page.get_by_role("option", name="завершено", exact=True)
    expect(done.locator(".rag-filter-count")).to_have_text("12")
    done.click()
    expect(page.get_by_text("Активных: 0", exact=True)).to_be_visible()
    table.get_by_role("button", name="Сортировать: Время, UTC", exact=True).click()
    table.get_by_label("Строк на странице", exact=True).click()
    page.get_by_role("option", name="10", exact=True).click()
    table.get_by_role("button", name="Следующая страница", exact=True).click()
    rows = table.locator("tbody tr")
    expect(rows).to_have_count(2)
    expect(rows.first).to_contain_text("11.11.2026")
    page.locator(".rag-page-heading").get_by_role("button", name="Обновить", exact=True).click()
    with sqlite3.connect(db.db_path) as conn:
        conn.execute("UPDATE index_runs SET status='failed' WHERE run_id='sample-12'")
    expect(rows).to_have_count(1, timeout=12000)
    expect(rows.first).to_contain_text("11.11.2026")
    expect(table.get_by_role("button", name="Предыдущая страница")).to_be_enabled()
