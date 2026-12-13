import asyncio
import sqlite3
import threading

import pytest
from nicegui.testing import user_simulation

from rag_catalog.ui import index_view as view
from rag_catalog.ui.state import PageState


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
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT name FROM sqlite_master").fetchall() == [("state_entries",)]


@pytest.mark.parametrize("outcome", ["loaded", "navigation", "error"])
def test_slow_dashboard_does_not_block_navigation(monkeypatch, outcome):
    state = PageState({}, screen="index", current_user={"role": "admin"})
    started, release, finished = (threading.Event() for _ in range(3))

    def snapshot(_state):
        started.set()
        try:
            assert release.wait(5)
            if outcome == "error":
                raise ValueError("test error")
            return dict(stats={"total": 0}, telemetry={}, settings={}, schedules=[], daily=[], gpu=False, db=None)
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
                await user.should_not_see("Pipeline индексации", retries=1)
                if outcome == "navigation":
                    state.screen = "shifts"
            finally:
                release.set()
            assert await asyncio.to_thread(finished.wait, 3)
            if outcome == "loaded":
                await user.should_see("Автозапуск по расписанию выключен")
                await user.should_see("Pipeline индексации")
                await user.should_not_see("Загружаю статистику индекса")
            elif outcome == "error":
                await user.should_see("Повторить")
            else:
                await asyncio.sleep(0.1)
                await user.should_not_see("Pipeline индексации")
                assert state.stage_status_timer is state.index_progress_timer is None

    asyncio.run(exercise())
