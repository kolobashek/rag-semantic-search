from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor

from rag_catalog.core.telemetry_db import TelemetryDB


def test_shift_read_timings_share_poll_queue_but_mutations_and_errors_do_not(tmp_path, monkeypatch):
    from rag_catalog.core import telemetry_db

    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    pending = []
    monkeypatch.setattr(telemetry_db._poll_writer, "submit", pending.append)
    db.queue_sync_poll(username="User", action="changes", details={})
    for action, ok in [("list", True), ("save", True), ("list", False)]:
        db.log_app_event(username="Test", screen="shifts", feature="shifts",
                         action=action, ok=ok, details={"duration_ms": 42})
    assert len(pending) == 1
    assert [(e["action"], bool(e["ok"])) for e in db.list_app_events()] == [("list", False), ("save", True)]
    pending[0]()
    event = db.list_app_events(feature="shifts", ok=True, action="list")[0]
    assert (event["screen"], event["username"], event["details"]) == ("shifts", "test", {"duration_ms": 42})
    assert db.list_app_events(feature="cloud_drive")[0]["screen"] == "api"


def test_ocr_result_records_engine_fallback_and_duration(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))

    db.save_ocr_file_result(
        "scan.pdf",
        123.0,
        text="line one\nline two",
        pages=2,
        chars=17,
        requested_engine="rapidocr",
        engine="tesseract",
        fallback_used=True,
        duration_ms=4321,
    )

    row = db.get_ocr_file_result("scan.pdf", 123.0)
    assert row is not None
    assert row["requested_engine"] == "rapidocr"
    assert row["engine"] == "tesseract"
    assert row["fallback_used"] == 1
    assert row["duration_ms"] == 4321
    assert row["line_count"] == 2


def test_telemetry_uses_multi_process_safe_rollback_journal(tmp_path) -> None:
    db_path = tmp_path / "telemetry.db"
    first = TelemetryDB(str(db_path))
    second = TelemetryDB(str(db_path))

    with sqlite3.connect(db_path) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"

    def write_events(db: TelemetryDB, prefix: str) -> None:
        for index in range(20):
            db.log_app_event(
                username=prefix,
                screen="ops",
                feature="sqlite",
                action=f"write_{index}",
            )

    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(lambda pair: write_events(*pair), [(first, "web"), (second, "bot")]))

    assert first.fetch_dicts("SELECT COUNT(*) AS count FROM app_events")[0]["count"] == 40


def test_search_logs_include_username_and_migrate(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))

    db.log_search(
        source="nicegui",
        query="passport",
        query_original="passport",
        query_used="passport",
        limit_value=10,
        file_type=None,
        content_only=False,
        results_count=3,
        duration_ms=42,
        ok=True,
        username="admin",
        details={"relevance_gate": {"rejected_count": 2}},
    )

    rows = db.fetch_dicts(
        "SELECT username, query, query_original, query_used, results_count, details_json FROM search_logs"
    )
    assert rows == [
        {
            "username": "admin",
            "query": "passport",
            "query_original": "passport",
            "query_used": "passport",
            "results_count": 3,
            "details_json": '{"relevance_gate": {"rejected_count": 2}}',
        }
    ]


def test_existing_search_logs_without_username_are_migrated_before_indexes(tmp_path) -> None:
    db_path = tmp_path / "telemetry.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE search_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                source TEXT NOT NULL,
                query TEXT NOT NULL,
                limit_value INTEGER,
                file_type TEXT,
                content_only INTEGER NOT NULL DEFAULT 0,
                results_count INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                ok INTEGER NOT NULL DEFAULT 1,
                error TEXT
            )
            """
        )
        conn.execute(
            """
            INSERT INTO search_logs (
                ts, source, query, limit_value, file_type, content_only,
                results_count, duration_ms, ok, error
            )
            VALUES ('2026-01-01T00:00:00+00:00', 'nicegui', 'old', 10, '', 0, 0, 1, 1, '')
            """
        )

    db = TelemetryDB(str(db_path))
    db.log_search(
        source="nicegui",
        query="new",
        query_original="new original",
        query_used="new expanded",
        limit_value=10,
        file_type=None,
        content_only=False,
        results_count=1,
        duration_ms=2,
        ok=True,
        username="admin",
    )

    rows = db.fetch_dicts(
        "SELECT query, query_original, query_used, username, details_json FROM search_logs ORDER BY id"
    )
    assert rows == [
        {"query": "old", "query_original": "old", "query_used": "old", "username": "", "details_json": "{}"},
        {
            "query": "new",
            "query_original": "new original",
            "query_used": "new expanded",
            "username": "admin",
            "details_json": "{}",
        },
    ]


def test_log_search_defaults_query_original_and_query_used_to_query(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    db.log_search(
        source="nicegui",
        query="исходный",
        limit_value=5,
        file_type=None,
        content_only=False,
        results_count=1,
        duration_ms=10,
        ok=True,
        username="u",
    )
    rows = db.fetch_dicts("SELECT query, query_original, query_used FROM search_logs")
    assert rows == [{"query": "исходный", "query_original": "исходный", "query_used": "исходный"}]


def test_app_events_are_logged(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))

    db.log_app_event(
        username="admin",
        screen="explorer",
        feature="favorites",
        action="add",
        details={"path": "O:\\Docs"},
    )

    rows = db.fetch_dicts("SELECT username, screen, feature, action, details_json FROM app_events")
    assert rows[0]["username"] == "admin"
    assert rows[0]["screen"] == "explorer"
    assert rows[0]["feature"] == "favorites"
    assert rows[0]["action"] == "add"
    assert "O:\\\\Docs" in rows[0]["details_json"]


def test_search_feedback_scores_are_aggregated(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    db.log_search_feedback(
        username="ivan",
        source="telegram",
        query="паспорт",
        result_path=r"O:\a.pdf",
        result_title="a.pdf",
        feedback=3,
    )
    db.log_search_feedback(
        username="ivan",
        source="telegram",
        query="паспорт",
        result_path=r"O:\a.pdf",
        result_title="a.pdf",
        feedback=-1,
    )
    db.log_search_feedback(
        username="ivan",
        source="telegram",
        query="договор",
        result_path=r"O:\a.pdf",
        result_title="a.pdf",
        feedback=-3,
    )

    assert db.get_search_feedback_scores(query="паспорт", paths=[r"O:\a.pdf"]) == {r"O:\a.pdf": 2}


def test_default_search_aliases_expand_query(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))

    expanded = db.expand_search_query("реквизиты спецмаш")

    assert "карточка предприятия" in expanded["expanded_query"].lower()
    assert any(group["key"] == "company_card" for group in expanded["groups"])

    vehicle = db.expand_search_query("touareg O50 vin")
    assert "фольксваген" in vehicle["expanded_query"].lower()
    assert "шильдик" in vehicle["expanded_query"].lower()
    assert any(group["key"] == "vehicle_volkswagen_touareg" for group in vehicle["groups"])
    assert any(group["key"] == "vehicle_vin_plate" for group in vehicle["groups"])

    service = db.expand_search_query("реквизиты обслуживания технических услуг")
    assert "техническое обслуживание" in service["expanded_query"].lower()
    assert any(group["key"] == "technical_services" for group in service["groups"])


def test_search_alias_group_can_be_saved_and_deleted(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))

    saved = db.save_search_alias_group(
        key="custom_docs",
        label="Внутренний документ",
        aliases=["служебная записка", "заявление"],
        negative_aliases=["личное заявление"],
    )

    assert saved["key"] == "custom_docs"
    expanded = db.expand_search_query("служебная записка")
    assert any(group["key"] == "custom_docs" for group in expanded["groups"])

    assert db.delete_search_alias_group(key="custom_docs") is True
    expanded = db.expand_search_query("служебная записка")
    assert not any(group["key"] == "custom_docs" for group in expanded["groups"])


def test_search_alias_candidates_use_positive_feedback(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    db.log_search_feedback(
        username="ivan",
        source="nicegui",
        query="возврат аванса",
        result_path=r"O:\Письма\Запрос на возврат аванса Альфа.docx",
        result_title="Запрос на возврат аванса Альфа.docx",
        feedback=3,
    )

    candidates = db.suggest_search_alias_candidates(limit=10)

    assert any("альфа" in item["candidate"] for item in candidates)


def test_index_settings_are_persisted_and_normalized(tmp_path) -> None:
    db_path = tmp_path / "telemetry.db"
    db = TelemetryDB(str(db_path))

    saved = db.save_index_settings(
        {
            "schedule_enabled": True,
            "cadence": "weekly",
            "time": "02:30",
            "stage": "small",
            "workers": 99,
            "max_chunks": 1500,
            "recreate": True,
            "ocr_enabled": True,
            "ocr_min_text_len": 0,
        }
    )

    assert saved["schedule_enabled"] is True
    assert saved["cadence"] == "weekly"
    assert saved["stage"] == "small"
    assert saved["workers"] == 32
    assert saved["ocr_min_text_len"] == 1

    reopened = TelemetryDB(str(db_path))
    loaded = reopened.get_index_settings()
    assert loaded["schedule_enabled"] is True
    assert loaded["time"] == "02:30"
    assert loaded["recreate"] is True

    saved_auto = db.save_index_settings({"workers": 0})
    assert saved_auto["workers"] == 0


def test_worker_pid_columns_are_added_for_legacy_index_and_ocr_tables(tmp_path) -> None:
    db_path = tmp_path / "telemetry.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE index_runs (
                run_id TEXT PRIMARY KEY,
                ts_started TEXT NOT NULL,
                ts_finished TEXT,
                status TEXT NOT NULL,
                catalog_path TEXT,
                collection_name TEXT,
                recreate INTEGER NOT NULL DEFAULT 0,
                total_files INTEGER NOT NULL DEFAULT 0,
                added_files INTEGER NOT NULL DEFAULT 0,
                updated_files INTEGER NOT NULL DEFAULT 0,
                skipped_files INTEGER NOT NULL DEFAULT 0,
                deleted_files INTEGER NOT NULL DEFAULT 0,
                error_files INTEGER NOT NULL DEFAULT 0,
                points_added INTEGER NOT NULL DEFAULT 0,
                note TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE ocr_runs (
                ocr_run_id TEXT PRIMARY KEY,
                ts_started TEXT NOT NULL,
                ts_updated TEXT NOT NULL,
                ts_finished TEXT,
                status TEXT NOT NULL,
                collection_name TEXT NOT NULL DEFAULT '',
                found_scanned INTEGER NOT NULL DEFAULT 0,
                processed_pdfs INTEGER NOT NULL DEFAULT 0,
                index_run_id TEXT,
                note TEXT NOT NULL DEFAULT ''
            )
            """
        )

    TelemetryDB(str(db_path))

    with sqlite3.connect(db_path) as conn:
        index_cols = {row[1] for row in conn.execute("PRAGMA table_info(index_runs)").fetchall()}
        ocr_cols = {row[1] for row in conn.execute("PRAGMA table_info(ocr_runs)").fetchall()}
    assert "worker_pid" in index_cols
    assert "worker_pid" in ocr_cols


def test_start_runs_save_worker_pid_and_active_index_lookup(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    run_id = db.start_index_run(
        catalog_path="O:\\Обмен",
        collection_name="catalog",
        recreate=False,
        worker_pid=11111,
    )
    ocr_run_id = db.start_ocr_run(
        collection_name="catalog",
        found_scanned=2,
        worker_pid=22222,
    )

    index_rows = db.fetch_dicts("SELECT run_id, worker_pid FROM index_runs WHERE run_id=?", [run_id])
    ocr_rows = db.fetch_dicts("SELECT ocr_run_id, worker_pid FROM ocr_runs WHERE ocr_run_id=?", [ocr_run_id])
    active = db.get_active_index_run()

    assert index_rows == [{"run_id": run_id, "worker_pid": 11111}]
    assert ocr_rows == [{"ocr_run_id": ocr_run_id, "worker_pid": 22222}]
    assert active is not None
    assert active["run_id"] == run_id
    assert active["worker_pid"] == 11111


def test_finalize_running_ocr_runs_updates_only_running_rows(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    running_id = db.start_ocr_run(collection_name="catalog", found_scanned=3)
    completed_id = db.start_ocr_run(collection_name="catalog", found_scanned=4)
    db.finish_ocr_run(ocr_run_id=completed_id, status="completed", processed_pdfs=4, note="done")

    closed = db.finalize_running_ocr_runs(status="cancelled", note="server_restart_recovery")
    rows = db.fetch_dicts(
        "SELECT ocr_run_id, status, note FROM ocr_runs WHERE ocr_run_id IN (?, ?) ORDER BY ocr_run_id",
        [running_id, completed_id],
    )
    row_by_id = {row["ocr_run_id"]: row for row in rows}

    assert closed == 1
    assert row_by_id[running_id]["status"] == "cancelled"
    assert "server_restart_recovery" in str(row_by_id[running_id]["note"] or "")
    assert row_by_id[completed_id]["status"] == "completed"


def test_telemetry_db_concurrent_search_writes(tmp_path) -> None:
    db = TelemetryDB(str(tmp_path / "telemetry.db"))
    total = 80

    def write_one(i: int) -> None:
        db.log_search(
            source=f"worker-{i % 8}",
            query=f"query-{i}",
            limit_value=10,
            file_type=None,
            content_only=False,
            results_count=i % 5,
            duration_ms=i,
            ok=True,
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write_one, range(total)))

    with sqlite3.connect(str(db.db_path)) as conn:
        rows = conn.execute("SELECT query FROM search_logs").fetchall()
    assert len(rows) == total
    assert {row[0] for row in rows} == {f"query-{i}" for i in range(total)}
