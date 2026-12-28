import asyncio
import sqlite3
import threading
from datetime import datetime, timedelta, timezone

import pytest
from nicegui.testing import user_simulation

from rag_catalog.ui import index_view as view
from rag_catalog.ui import system
from rag_catalog.ui.state import PageState


def test_busy_scheduler_records_only_due_attempts_and_later_launch_wins(tmp_path):
    from rag_catalog.core.telemetry_db import TelemetryDB

    db = TelemetryDB(str(tmp_path / "night.db"))
    db.save_index_schedule(stage="nightly_quick", cadence="daily", time="03:00", days=[])
    slots = db.list_index_schedules()
    now = datetime(2026, 12, 14, 3, 5).astimezone()
    system._record_nightly_deferral(db.db_path, now - timedelta(minutes=10))
    assert "отложена" not in view._nightly_summary(db, slots)
    with sqlite3.connect(db.db_path) as writer:
        writer.execute("BEGIN IMMEDIATE")
        system._record_nightly_deferral(db.db_path, now)
    summary = view._nightly_summary(db, slots)
    assert "14.12 03:05" in summary and "планировщик занят" in summary
    assert "успешных проходов нет" in summary
    assert not db.list_index_schedules()[0]["last_run_at"]
    assert "отложена" not in view._nightly_summary(db, [{**slots[0], "id": "different"}])
    db.log_app_event(username="system", screen="index", feature="scheduler", action="launched",
                     details={"id": slots[0]["id"], "stage": "nightly_quick", "pid": 42})
    with sqlite3.connect(db.db_path) as writer:
        writer.execute("UPDATE app_events SET ts=? WHERE action='launched'",
                       ((now + timedelta(minutes=1)).astimezone(timezone.utc).isoformat(),))
    summary = view._nightly_summary(db, slots)
    assert "отложена" not in summary and "запуск планировщиком" in summary
    assert "успешных проходов нет" in summary
    marker = tmp_path / "night.db.scheduler-wait.json"
    for bad_data in ('{"ids":', '{"ts":null,"ids":[]}', '[]'):
        marker.write_text(bad_data, encoding="utf-8")
        assert view._nightly_summary(db, slots) == summary


def test_lock_contention_never_dispatches_or_writes_from_session_fallback(tmp_path, monkeypatch):
    from unittest.mock import Mock

    from filelock import FileLock

    cfg = {"telemetry_db_path": str(tmp_path / "night.db")}
    monkeypatch.setattr("rag_catalog.core.rag_core.load_config", lambda: cfg)
    record = Mock()
    monkeypatch.setattr(system, "_record_nightly_deferral", record)
    monkeypatch.setattr(system, "_dispatch_schedules", lambda *_: pytest.fail("busy scheduler dispatched"))
    with FileLock(cfg["telemetry_db_path"] + ".scheduler.lock"):
        system._run_scheduler_tick(cfg, interactive_fallback=True)
        record.assert_not_called()
        system._run_scheduler_tick(cfg)
        record.assert_called_once()


def test_nightly_dashboard_distinguishes_schedule_from_completed_stages():
    class DB:
        def fetch_dicts(self, sql, args=None):
            if 'SELECT ts,details_json' in sql:
                if args[0] != "session_fallback_blocked":
                    return []
                return [{"ts": "2026-12-13T04:05:00+07:00",
                         "details_json": '{"stage":"nightly_quick","id":"night","error":"WinError 5"}'}]
            if "status='completed'" in sql:
                return [{"ts_finished": "2026-11-29T03:12:00+07:00"}]
            return [{"ts_started": "2026-12-13T03:00:00+07:00", "status": "failed",
                     "note": "database is locked /private-path"}]

    row = {"id": "night", "stage": "nightly_quick", "enabled": 1, "time": "03:00"}
    result = view._nightly_summary(DB(), [row])
    assert "резервный запуск" in result and "WinError 5" in result
    assert "последний успех" in result and "база занята" in result and "private-path" not in result
    assert view._nightly_summary(DB(), [{**row, "enabled": 0}]) == ""


def test_legacy_nightly_success_matches_launch_time_and_pid(tmp_path):
    class DB:
        def fetch_dicts(self, sql, args=()):
            return [dict(row) for row in conn.execute(sql, args)]

    with sqlite3.connect(tmp_path / 'history.db') as conn:
        conn.row_factory = sqlite3.Row
        conn.executescript("""
            CREATE TABLE app_events(ts,feature,action,details_json);
            CREATE TABLE index_runs(ts_started,ts_finished,status,note,worker_pid);
            INSERT INTO app_events VALUES('2026-11-28T20:00:00+00:00','scheduler','launched',
                '{"stage":"nightly_quick","pid":77,"id":"night"}');
            INSERT INTO index_runs VALUES('2026-11-28T20:00:20+00:00','2026-11-28T20:10:00+00:00','completed','ok',77);
            INSERT INTO index_runs VALUES('2026-12-05T20:00:20+00:00','2026-12-05T20:10:00+00:00','completed','ok',77);
        """)
        slot = {"id": "night", "stage": "nightly_quick", "enabled": 1, "time": "03:00"}
        assert ".11 " in view._nightly_summary(DB(), [slot])
        conn.execute("DELETE FROM index_runs WHERE ts_started LIKE '2026-11%'")
        assert "успешных проходов нет" in view._nightly_summary(DB(), [slot])
    conn.close()


def test_nightly_finished_with_file_errors_is_not_a_clean_success(tmp_path):
    class DB:
        def fetch_dicts(self, sql, args=()):
            if "SELECT ts,details_json" in sql:
                return []
            return [dict(status="completed", ts_started="2026-12-22T20:00:00Z",
                         ts_finished="2026-12-22T20:10:00Z", error_files=39)]

    slot = dict(id="night", stage="nightly_quick", enabled=1, time="03:00")
    summary = view._nightly_summary(DB(), [slot])
    assert "ошибок: 39" in summary and "последний успех" not in summary


def test_dashboard_coverage_counts_partial_but_not_failed_or_deferred(tmp_path):
    with sqlite3.connect(tmp_path / "index_state.db") as db:
        db.execute("CREATE TABLE state_entries(extension, size_bytes, stage, status)")
        db.executemany("INSERT INTO state_entries VALUES ('.docx',?,?,?)", [
            (30, "content", "ok"), (40, "partial", ""), (10, "partial", "error"),
            (50, "metadata", "deferred_ocr"), (0, "empty", "unreadable"),
            (0, "error", "error"), (35, "content", "reindexing"),
        ])
    stats = view._read_index_stats({"qdrant_db_path": str(tmp_path)})
    assert stats["by_stage"]["partial"] == 2
    assert view._coverage_display(stats) == (
        "2 / 7", 2 / 7, "Полностью: 1 · частично: 1 · без покрытия: 5 (с пометкой «0 байт»: 1)",
    )


def test_dashboard_stats_only_need_existing_entries(tmp_path):
    path = tmp_path / "index_state.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE state_entries(extension, size_bytes, stage)")
        db.executemany("INSERT INTO state_entries VALUES(?,?,?)", [
            (".pdf", 4, "content"), (".pdf", 6, ""), (".txt", 3, "metadata"),
        ])
    stats = view._read_index_stats({"qdrant_db_path": str(tmp_path)})
    assert (stats["total"], stats["total_size_bytes"]) == (3, 13)
    assert stats["by_ext_size"] == {".pdf": 10, ".txt": 3}
    assert stats["by_stage"] == {"metadata": 2, "content": 1}
    assert view._coverage_display(stats)[0] == "1 / 3"
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT name FROM sqlite_master").fetchall() == [("state_entries",)]


def test_ocr_inventory_dates_only_current_results_with_text(tmp_path):
    with sqlite3.connect(tmp_path / "index_state.db") as db:
        db.execute("CREATE TABLE state_entries(full_path, extension, size_bytes, mtime, stage, status, indexed_stage)")
        db.executemany("INSERT INTO state_entries VALUES (?,'.pdf',10,10,'metadata','deferred_ocr','small')",
                       [(name,) for name in ("first", "latest", "empty", "error", "obsolete", "missing")])
    path = tmp_path / "telemetry.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE ocr_file_results(file_path, file_mtime, status, pages, char_count, ts_processed)")
        db.executemany("INSERT INTO ocr_file_results VALUES (?,?,?,1,?,?)", [
            ("latest", 10, "ok", 42, "2026-12-20T07:18:33+00:00"),
            ("first", 10, "ok", 30, "2026-12-20T08:18:33+05:00"),
            ("empty", 10, "ok", 0, "2026-12-21T11:00:00Z"),
            ("error", 10, "error", 42, "2026-12-21T12:00:00Z"),
            ("obsolete", 1, "ok", 30, "2026-12-21T13:00:00Z"),
            ("removed", 10, "ok", 50, "2026-12-21T14:00:00Z"),
        ])
    inventory = view._read_ocr_inventory(dict(telemetry_db_path=str(path), qdrant_db_path=str(tmp_path)))
    assert inventory["latest_recognized_at"] == "2026-12-20T07:18:33+00:00"
    title, ratio, details = view._ocr_inventory_summary(inventory)
    assert "Распознано 2 из 6" in title and ratio == pytest.approx(2 / 6)
    assert "без текста 1" in details and "с ошибкой 1" in details and "без результата 2" in details
    assert view._ocr_inventory_summary({"found": True, "eligible_total": 0})[1:] == (0, "")
    assert view._ocr_inventory_summary({"found": True, "state_error": "busy"})[1:] == (0, "")


def test_ocr_run_and_archive_snapshot_stay_independent_during_live_poll(monkeypatch):
    from unittest.mock import Mock

    state = PageState({}, screen="index", current_user={"role": "admin"})
    started = datetime(2026, 5, 22, 10, 30).astimezone().isoformat()
    result_at = datetime(2026, 12, 20, 14, 18, 33).astimezone().isoformat()
    last = dict(status="completed", ts_started=started, found_scanned=32, processed_pdfs=31)
    large = dict(stage="large", status="running", processed_files=123, total_files=456)
    small = dict(stage="small", status="completed", processed_files=39, total_files=39, error_files=39)
    telemetry = dict(last_ocr=last, active_stages=[large], latest_stages=[small])
    read_inventory = Mock(return_value=dict(found=True, eligible_total=200, recognized_files=150,
                                          latest_recognized_at=result_at, pending_candidates=50))
    monkeypatch.setattr(view, "_read_ocr_inventory", read_inventory)
    monkeypatch.setattr(view, "_load_dashboard", lambda _: dict(stats={"total": 0}, telemetry=telemetry,
                                                               settings={}, schedules=[], daily=[], gpu=False, db=None))
    monkeypatch.setattr(view, "_dashboard_progress", lambda _: telemetry)

    def root():
        view.render_index_screen(state, render_fn=root, access_denied=lambda **_: pytest.fail("unexpected denial"))

    async def exercise():
        async with user_simulation(root) as user:
            await user.open("/")
            await user.should_see("Последний отдельный запуск OCR")
            await user.should_see("22.05.2026 10:30:00")
            await user.should_see("обработано 31 из 32 файлов")
            await user.should_see("Завершено с ошибками")
            await user.should_not_see("97%")
            await user.should_see("Без результата 50")
            read_inventory.assert_called_once()
            user.find("Подробная статистика OCR").click()
            await user.should_see("Распознано 150 из 200 подходящих файлов (75,0%)")
            await user.should_see("Последний результат OCR с текстом — 20.12.2026 14:18:33")
            await user.should_see("обработано 31 из 32 файлов")
            telemetry["active_ocr"] = dict(status="running", found_scanned=8, processed_pdfs=3)
            small["error_files"] = 0
            await state.index_progress_timer.callback()
            await user.should_not_see("Завершено с ошибками")
            await user.should_see("Текущий отдельный запуск OCR")
            await user.should_see("Обработано 3 из 8 файлов")
            await user.should_see("123 / 456")
            await user.should_see("22.05.2026")
            await user.should_see("Распознано 150 из 200")
            await user.should_see("20.12.2026 14:18:33")
            read_inventory.assert_called_once()

    asyncio.run(exercise())


@pytest.mark.parametrize("outcome", ["loaded", "external", "navigation", "error"])
def test_slow_dashboard_does_not_block_navigation(monkeypatch, outcome):
    state = PageState({}, screen="index", current_user={"role": "admin"})
    started, release, finished = (threading.Event() for _ in range(3))

    def snapshot(_state):
        started.set()
        try:
            assert release.wait(5)
            if outcome == "error":
                raise ValueError("test error")
            telemetry = {}
            if outcome == "external":
                telemetry["external"] = ("Внешняя очередь: обработка", "Отчёт отдельной очереди")
            return dict(stats={"total": 0}, telemetry=telemetry, settings={}, schedules=[], daily=[], gpu=False, db=None)
        finally:
            finished.set()

    monkeypatch.setattr(view, "_load_dashboard", snapshot)

    def root():
        view.render_index_screen(state, render_fn=root, access_denied=lambda **_: pytest.fail("unexpected denial"))

    async def exercise():
        async with user_simulation(root) as user:
            await user.open("/")
            try:
                await user.should_see("Загружаю статистику индекса")
                assert await asyncio.to_thread(started.wait, 3)
                await user.should_not_see("Запуски по этапам", retries=1)
                if outcome == "navigation":
                    state.screen = "shifts"
            finally:
                release.set()
            assert await asyncio.to_thread(finished.wait, 3)
            if outcome in ("loaded", "external"):
                await user.should_see("Автозапуск по расписанию выключен")
                await user.should_see("Запуски по этапам")
                await user.should_not_see("Загружаю статистику индекса")
                if outcome == "external":
                    await user.should_see("Отчёт отдельной очереди")
                    await user.should_see("Внешняя очередь: обработка")
                    await user.should_not_see("Нет активных задач")
            elif outcome == "error":
                await user.should_see("Повторить")
            else:
                await asyncio.sleep(0.1)
                await user.should_not_see("Запуски по этапам")
                assert state.stage_status_timer is state.index_progress_timer is None

    asyncio.run(exercise())


def test_history_calendar_keeps_gaps_and_counts_checks_per_stage():
    today = datetime(2026, 12, 28).date()
    rows = [
        dict(day="2026-09-29", stage="metadata", added=200),
        dict(day="2026-09-30", stage="metadata", added=0),
        dict(day="2026-12-27", stage="metadata", added=1, updated=4),
        dict(day="2026-12-27", stage="small", added=5),
        dict(day="2026-12-29", stage="small", added=500),
    ]
    daily = view._calendar(rows, 90, "changes", today=today)
    assert len(daily) == 90
    assert next(iter(daily)) == "2026-09-30"
    assert daily["2026-09-30"] == 0
    assert daily["2026-10-01"] is None
    assert daily["2026-12-27"] == 10
    assert list(daily)[-1] == "2026-12-28"
    assert view._calendar(rows, 7, "changes", today=today, stage="small")["2026-12-27"] == 5
    assert view._phase_name("large", dict(run_note="stage=nightly_quick | ok")) == "Ночная дозагрузка"
    assert view._phase_name("large", dict(run_note="stage=all | ok")) == "Полный проход"


def test_ocr_reasons_show_only_the_intersection_with_missing_content():
    inventory = dict(uncovered_pending=7, uncovered_empty=9, uncovered_recognized=3, uncovered_error=1,
                     recognized_files=122, pending_candidates=14)
    summary = view._uncovered_ocr_summary(inventory, dict(uncovered_by_status={"empty": 13, "deferred_ocr": 12}))
    assert "Из 25" in summary and "вне выборки OCR 5" in summary
    assert "без результата OCR 7" in summary and "отсутствует в индексе 3" in summary
    assert "122" not in summary and "14" not in summary
