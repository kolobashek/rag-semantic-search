"""An isolated dashboard, including an old OCR run unrelated to current coverage."""
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_employee_access_browser import sign_in

from rag_catalog.core.index_state_db import IndexStateDB
from rag_catalog.core.telemetry_db import TelemetryDB


def sample_index(root):
    db = TelemetryDB(str(root / "telemetry.db"))
    db.save_index_schedule(label="Вечерняя проверка", enabled=False, time="23:00", cadence="daily", days=[], stage="metadata")
    db.save_index_schedule(label="Проверка сканов", enabled=False, time="04:00", cadence="weekly", days=["Mon"], stage="ocr")
    now = datetime.now(timezone.utc)
    with sqlite3.connect(db.db_path) as con:
        con.execute("""INSERT INTO ocr_runs(ocr_run_id, ts_started, ts_updated, status, found_scanned, processed_pdfs)
                        VALUES ('sample-ocr','2026-05-22T10:00:00Z','2026-05-22T10:00:00Z','completed',32,31)""")
        con.executemany("""INSERT INTO ocr_file_results(file_path,file_mtime,status,pages,char_count,ts_processed)
                            VALUES (?,10,?,1,?,?)""",
                        [(f"{i}.pdf", "ok" if i != 5 else "empty", 50 if i != 5 else 0, now.isoformat())
                         for i in range(6)])
        for i, back in enumerate((0, 3, 5, 23, 24, 28, 39, 43, 61, 88, 90)):
            start = now - timedelta(days=back)
            t = start.isoformat()
            end = (start + timedelta(seconds=90)).isoformat()
            run = f"sample-{i}"
            con.execute("""INSERT INTO index_runs(run_id,ts_started,ts_finished,status,note)
                            VALUES (?,?,?,'completed','stage=all')""", (run, t, end))
            for stage in ("metadata", "small", "large"):
                con.execute("""INSERT INTO index_stage_progress(run_id,stage,ts_started,ts_updated,ts_finished,
                            status,total_files,processed_files,skipped_files,added_files,updated_files,error_files)
                            VALUES (?,?,?,?,?,'completed',10,10,?,?,1,0)""", (run, stage, t, end, end, 9-i%6, i%6))
    path = root / "index_state.db"
    IndexStateDB(str(path))
    with sqlite3.connect(path) as con:
        con.executemany("""INSERT INTO state_entries(full_path,extension,size_bytes,mtime,stage,status,indexed_stage,updated_at)
                            VALUES (?,'.pdf',10,10,?,?,'small',?)""",
                        [(f"{i}.pdf", stage, status, now.isoformat()) for i, (stage, status) in enumerate(
                            [("content", "ok")] * 4 + [("metadata", "ok"), ("empty", "empty"),
                                                     ("metadata", "deferred_ocr"), ("partial", "ok")])])
    return db


def test_index_shows_inventory_before_run_history_and_calendar(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    db = sample_index(Path(auth.db_path).parent)
    sign_in(page, url, "pilot-smoke-admin", password)
    page.locator('.rag-nav-tab[data-rag-usage="navigation.index"]').click()
    expect(page.get_by_text("Без текста в индексе · 3", exact=True)).to_be_visible()
    expect(page.get_by_text("Распознано 5 из", exact=False)).to_be_visible()
    expect(page.get_by_text("обработано 31 из 32", exact=False)).to_be_hidden()
    page.get_by_text("Подробная статистика OCR", exact=True).click()
    expect(page.get_by_text("обработано 31 из 32", exact=False)).to_be_visible()
    page.get_by_role("tab", name="Расписание", exact=True).click()
    page.get_by_text("Вечерняя проверка", exact=True).dblclick()
    dialog = page.get_by_role("dialog")
    expect(dialog.locator('[role="checkbox"][aria-checked=true]')).to_have_count(7)
    dialog.get_by_role("button", name="Отмена", exact=True).click()
    page.get_by_role("tab", name="Параметры", exact=True).click()
    expect(page.get_by_text("Распознавание сканов", exact=True)).to_be_visible()
    page.get_by_label("Потоки чтения", exact=True).fill("12")
    page.get_by_role("button", name="Отменить", exact=True).click()
    page.get_by_role("tab", name="История и график", exact=True).click()
    page.get_by_label("Период", exact=True).click()
    page.get_by_role("option", name="90 дней", exact=True).click()
    expect(page.get_by_text("Дней с записями: 10 из 90", exact=False)).to_be_visible()
    expect(page.locator(".rag-index-chart canvas")).to_be_visible()
    assert len(db.get_daily_index_stats(days=90)) == 30
    page.set_viewport_size({"width": 390, "height": 844})
    for name in ("История и график", "Параметры", "Расписание", "Состояние"):
        page.get_by_role("tab", name=name, exact=True).click()
        page.wait_for_timeout(300)
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth+2"), name
