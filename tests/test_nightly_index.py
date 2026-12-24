from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from rag_catalog.core import index_rag, nightly_index
from rag_catalog.core.telemetry_db import TelemetryDB
from rag_catalog.ui import system


def test_daily_slot_roundtrip(tmp_path):
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    db.save_index_schedule(stage=nightly_index.STAGE, cadence="daily", time="03:00", days=[])
    rows = db.list_index_schedules()
    assert len(rows) == 1 and rows[0]["stage"] == nightly_index.STAGE
    start = datetime(2026, 11, 29, 3).astimezone()  # Sunday in the server's local time.
    for minutes, expected in [(-1, False), (0, True), (10, True), (179, True), (180, False), (600, False)]:
        assert bool(system._schedules_due(rows, now=start + timedelta(minutes=minutes))) == expected
    rows[0]["last_run_at"] = start.isoformat()
    assert not system._schedules_due(rows, now=start + timedelta(minutes=1))


def test_overnight_retry_window_never_spills_into_workday():
    assert nightly_index.start_window_seconds(5, 58) == 120
    assert nightly_index.start_window_seconds(0, 15) == 10800
    assert nightly_index.start_window_seconds(10, 0) == 600


@pytest.mark.parametrize("busy", ["scheduler", "worker"])
def test_external_reservation_blocks_dispatch_recovery_and_manual_launch(monkeypatch, tmp_path, busy):
    from filelock import FileLock, Timeout

    cfg = {"telemetry_db_path": str(tmp_path / "telemetry.db"), "qdrant_db_path": str(tmp_path / "data")}
    scheduler = cfg["telemetry_db_path"] + ".scheduler.lock"
    worker = str(tmp_path / "data" / ".nightly-worker.lock")
    dispatch, recovery, deferred = Mock(), Mock(), Mock()
    monkeypatch.setattr("rag_catalog.core.rag_core.load_config", lambda: cfg)
    monkeypatch.setattr(system, "_dispatch_schedules", dispatch)
    monkeypatch.setattr(system, "_record_nightly_deferral", deferred)
    monkeypatch.setattr(system, "_recover_background_tasks", recovery)

    with FileLock(scheduler if busy == "scheduler" else worker, timeout=0):
        system._run_scheduler_tick(cfg)
        system._run_recovery_cycle(cfg, recovery_note="test", allow_failed_restart=True)
        with pytest.raises(system._IndexWindowBusy):
            with system._index_launch_window(cfg):
                pytest.fail("manual launch bypassed the external reservation")
        dispatch.assert_not_called()
        recovery.assert_not_called()
        deferred.assert_called_once()

    # A name left behind is not a lock. A spawned worker must be able to acquire
    # its own lease while other dispatchers still wait.
    with system._index_launch_window(cfg):
        with pytest.raises(Timeout):
            FileLock(scheduler, timeout=0).acquire()
        with FileLock(worker, timeout=0):
            pass
    system._run_scheduler_tick(cfg)
    system._run_recovery_cycle(cfg, recovery_note="test", allow_failed_restart=True)
    dispatch.assert_called_once_with(cfg, False)
    recovery.assert_called_once_with(cfg, recovery_note="test", allow_failed_restart=True)


@pytest.mark.parametrize("mib,source_ready", [(4096, True), (4095, True), (8192, False), (8192, True)])
def test_scheduler_respects_budget(monkeypatch, tmp_path, mib, source_ready):
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    db.save_index_schedule(stage=nightly_index.STAGE)
    db.save_index_settings({"workers": 8, "ocr_enabled": True, "recreate": True, "max_chunks": 0})
    cfg = {"telemetry_db_path": str(db.db_path), "catalog_path": str(tmp_path if source_ready else tmp_path / "missing"),
           "index_read_workers": 2}
    monkeypatch.setattr("rag_catalog.core.rag_core.load_config", lambda: cfg)
    monkeypatch.setattr(system, "_schedules_due", lambda rows: rows)
    monkeypatch.setattr(nightly_index.psutil, "virtual_memory", lambda: SimpleNamespace(available=mib << 20))
    launch = Mock(return_value=123)
    monkeypatch.setattr(system, "_launch_indexer", launch)
    system._run_scheduler_tick(cfg)
    if mib >= 4096 and source_ready:
        launch.assert_called_once_with(cfg, stage=nightly_index.STAGE, workers=2 if mib >= 8192 else 1, max_chunks=5,
                                       skip_inline_ocr=True, force_ocr=False, recreate=False)
        assert db.list_index_schedules()[0]["last_run_at"]
    else:
        launch.assert_not_called()
        assert not db.list_index_schedules()[0]["last_run_at"]
        assert db.fetch_dicts("SELECT action FROM app_events ORDER BY id DESC LIMIT 1")[0]["action"] == "launch_blocked"


@pytest.mark.parametrize("configured,mib,expected", [(0, 32000, 1), (1, 32000, 1), (2, 8191, 1),
                                                     (2, 8192, 2), (32, 32000, 2)])
def test_nightly_cli_never_requests_large_or_ocr(monkeypatch, tmp_path, configured, mib, expected):
    config = dict(index_rag.load_config(), log_file="", catalog_path=str(tmp_path), qdrant_db_path=str(tmp_path),
                  index_read_workers=configured)
    monkeypatch.setattr(index_rag, "load_config", lambda: config)
    monkeypatch.setattr(nightly_index, "check_resources", lambda _: mib)
    engine = Mock()
    engine.index_all_stages.return_value = {}
    engine._run_deleted_files = 0
    create = Mock(return_value=engine)
    monkeypatch.setattr(index_rag, "RAGIndexer", create)
    monkeypatch.setattr("sys.argv", ["index_rag", "--stage", nightly_index.STAGE, "--skip-config-check"])
    index_rag.main()
    args = create.call_args.kwargs
    assert (args["read_workers"], args["skip_ocr"], args["recreate_collection"], args["max_chunks_per_file"]) == (expected, True, False, 5)
    assert engine.nightly
    engine.index_all_stages.assert_called_once_with(stages=["metadata", "small"])
    engine.index_directory.assert_not_called()


def test_busy_nightly_worker_never_runs_second_copy(tmp_path, monkeypatch):
    from filelock import FileLock

    cfg = dict(index_rag.load_config(), log_file="", qdrant_db_path=str(tmp_path))
    monkeypatch.setattr(index_rag, "load_config", lambda: cfg)
    monkeypatch.setattr(index_rag, "_run_parsed", lambda *args: pytest.fail("duplicate worker"))
    monkeypatch.setattr("sys.argv", ["index_rag", "--stage", nightly_index.STAGE])
    with FileLock(tmp_path / ".nightly-worker.lock"):
        index_rag.main()


def test_disk_o_session_slot_is_nightly_only():
    from datetime import datetime

    now = datetime(2026, 12, 24, 3, 0, 3)
    due = [dict(stage=nightly_index.STAGE, time="03:00")]
    assert system._session_owns_slot("O:/share", due, now)
    assert not system._session_owns_slot("D:/share", due, now)
    assert not system._session_owns_slot("O:/share", due, now.replace(minute=2))
    assert not system._session_owns_slot("O:/share", due + [dict(stage="ocr")], now)
    assert not system._session_owns_slot("O:/share", [], now)
    assert nightly_index.TAIL_POINTS >= nightly_index.TAIL_PER_FILE * nightly_index.TAIL_FILES


def test_fallback_os_failure_is_recorded_without_paths_and_retries(tmp_path, monkeypatch):
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    db.save_index_schedule(stage=nightly_index.STAGE)
    cfg = {"telemetry_db_path": str(db.db_path), "catalog_path": str(tmp_path)}
    slot = db.list_index_schedules()[0]
    system._log_scheduler_event(db, "launch_blocked", ok=False, details={
        "id": slot["id"], "stage": nightly_index.STAGE, "error": nightly_index.SOURCE_UNAVAILABLE})
    monkeypatch.setattr(system, "_schedules_due", lambda rows: rows)
    monkeypatch.setattr(nightly_index, "check_resources", lambda *_: 4096)
    failure = PermissionError(13, "private path")
    failure.winerror = 5
    launch = Mock(side_effect=[failure, 123])
    monkeypatch.setattr(system, "_launch_indexer", launch)
    system._dispatch_schedules(cfg, True)
    event = db.fetch_dicts("SELECT action,details_json FROM app_events ORDER BY id DESC LIMIT 1")[0]
    assert event['action'] == 'session_fallback_blocked'
    assert 'WinError 5' in event['details_json'] and 'private path' not in event['details_json']
    assert not db.list_index_schedules()[0]['last_run_at']
    system._dispatch_schedules(cfg, True)
    assert db.list_index_schedules()[0]['last_run_at']


def test_session_fallback_requires_recent_source_failure_for_this_schedule(tmp_path, monkeypatch):
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    db.save_index_schedule(stage=nightly_index.STAGE)
    db.save_index_schedule(stage="ocr")
    slot = next(s for s in db.list_index_schedules() if s["stage"] == nightly_index.STAGE)
    cfg = {"telemetry_db_path": str(db.db_path), "catalog_path": str(tmp_path)}
    monkeypatch.setattr("rag_catalog.core.rag_core.load_config", lambda: cfg)
    monkeypatch.setattr(system, "_schedules_due", lambda rows: [s for s in rows if not s["last_run_at"]])
    monkeypatch.setattr(nightly_index.psutil, "virtual_memory", lambda: SimpleNamespace(available=4096 << 20))
    launch = Mock(return_value=123)
    monkeypatch.setattr(system, "_launch_indexer", launch)
    monkeypatch.setattr(system, "_launch_ocr", lambda *a, **k: pytest.fail("unexpected OCR"))
    for reason in ("low RAM", nightly_index.SOURCE_UNAVAILABLE):
        system._log_scheduler_event(db, "launch_blocked", ok=False, details={
            "id": slot["id"], "stage": nightly_index.STAGE, "error": reason})
        system._run_scheduler_tick(cfg, interactive_fallback=True)
        assert launch.call_count == int(reason == nightly_index.SOURCE_UNAVAILABLE)
    system._run_scheduler_tick(cfg, interactive_fallback=True)
    launch.assert_called_once_with(cfg, stage=nightly_index.STAGE, workers=1, max_chunks=5,
                                  recreate=False, skip_inline_ocr=True, force_ocr=False)


@pytest.mark.parametrize("active", [False, True])
def test_watchdog_never_relaunches_nightly_run(monkeypatch, active):
    row = {"run_id": "night", "note": "stage=nightly_quick | interrupted", "ts_started": datetime.now().astimezone().isoformat()}
    db = Mock()
    db.get_index_settings.return_value = {}
    db.get_active_index_run.return_value = row if active else None
    db.get_active_ocr_run.return_value = None
    db.fetch_dicts.side_effect = lambda sql, *args: [row] if "FROM index_runs" in sql else []
    monkeypatch.setattr(system, "TelemetryDB", lambda _: db)
    monkeypatch.setattr(system, "_find_live_running_index_run", lambda _: None)
    monkeypatch.setattr(system, "_find_live_running_ocr_run", lambda _: None)
    launch = Mock()
    monkeypatch.setattr(system, "_launch_indexer", launch)
    system._recover_background_tasks({}, allow_failed_restart=True)
    launch.assert_not_called()


def test_nightly_reduces_readers_before_content_stage(monkeypatch, tmp_path):
    monkeypatch.setattr(nightly_index, "check_resources", Mock(side_effect=[16384, 6144]))
    engine = SimpleNamespace(nightly=True, read_workers=2, catalog_path=tmp_path)
    calls = []

    def run(*, stage):
        calls.append((stage, engine.read_workers))
        return {}

    engine.index_directory = run
    index_rag.RAGIndexer.index_all_stages(engine, list(nightly_index.PHASES))
    assert calls == [("metadata", 2), ("small", 1)]


def test_nightly_does_not_start_quick_phase_under_memory_pressure(monkeypatch, tmp_path):
    check = Mock(side_effect=[8192, RuntimeError("low RAM")])
    monkeypatch.setattr(nightly_index, "check_resources", check)
    engine = SimpleNamespace(nightly=True, read_workers=2, catalog_path=tmp_path, index_directory=Mock(return_value={}))
    with pytest.raises(RuntimeError, match="low RAM"):
        index_rag.RAGIndexer.index_all_stages(engine, list(nightly_index.PHASES))
    engine.index_directory.assert_called_once_with(stage="metadata")


def test_tail_checks_night_window_time_memory_and_cpu(monkeypatch, tmp_path):
    clock = SimpleNamespace(hour=3)
    monkeypatch.setattr(nightly_index, "datetime", SimpleNamespace(now=lambda: clock))
    monkeypatch.setattr(nightly_index.psutil, "virtual_memory", lambda: SimpleNamespace(available=4096 << 20))
    monkeypatch.setattr(nightly_index.psutil, "cpu_percent", lambda interval: 79)
    assert nightly_index.tail_stop_reason(tmp_path, float("inf")) == ""
    assert nightly_index.tail_stop_reason(tmp_path, 0)
    clock.hour = 6
    assert nightly_index.tail_stop_reason(tmp_path, float("inf"))
    clock.hour = 5
    monkeypatch.setattr(nightly_index.psutil, "cpu_percent", lambda interval: 80)
    assert "процессора" in nightly_index.tail_stop_reason(tmp_path, float("inf"))
    monkeypatch.setattr(nightly_index.psutil, "virtual_memory", lambda: SimpleNamespace(available=4095 << 20))
    assert "RAM" in nightly_index.tail_stop_reason(tmp_path, float("inf"))


def test_tail_limits_input_and_rejects_stale_uncovered_and_cloud_entries():
    tasks = [dict(state_key=str(i), size_bytes=1, fingerprint="fp") for i in range(100)]
    state = {t["state_key"]: dict(status="ok", stage="partial", extension=".docx",
                                  indexed_chunks=5, fingerprint="fp") for t in tasks}
    assert len(nightly_index.select_tail(tasks, state)) == nightly_index.TAIL_FILES
    for t in tasks:
        t["size_bytes"] = 8 << 20
    assert len(nightly_index.select_tail(tasks, state)) == 4
    state["0"]["status"] = "deferred_ocr"
    state["1"]["fingerprint"] = "old"
    state["2"]["cloud_file_id"] = "id"
    tasks[3]["size_bytes"] += 1
    state["4"]["stage"] = "content"
    assert nightly_index.select_tail(tasks[:5], state) == []
