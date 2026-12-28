"""Cross-check coverage against OCR results for the current file versions."""
import sqlite3
from datetime import datetime

from rag_catalog.ui.helpers import _read_ocr_inventory


def test_ocr_inventory_intersects_current_results_with_uncovered_and_can_refresh(tmp_path):
    with sqlite3.connect(tmp_path / "index_state.db") as db:
        db.execute("CREATE TABLE state_entries(full_path, extension, size_bytes, mtime, stage, status, indexed_stage)")
        db.executemany("INSERT INTO state_entries VALUES (?,'.pdf',10,10,?,?,'small')", [
            ("covered", "content", "ok"), ("partial", "partial", ""), ("missing", "metadata", "deferred_ocr"),
            ("stale", "metadata", "deferred_ocr"), ("not-indexed", "metadata", "ok"),
            ("failed", "content", "error"), ("blank", "empty", "empty"), ("small", "metadata", "ok"),
        ])
    path = tmp_path / "telemetry.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE ocr_file_results(file_path, file_mtime, status, pages, char_count)")
        db.executemany("INSERT INTO ocr_file_results VALUES (?,?,?,1,?)", [
            ("covered", 10, "empty", 0), ("partial", 10, "ok", 1), ("stale", 8, "ok", 9),
            ("not-indexed", 10, "ok", 12), ("failed", 10, "error", 0), ("blank", 10, "ok", 0),
        ])
    cfg = dict(telemetry_db_path=str(path), qdrant_db_path=str(tmp_path))
    first = _read_ocr_inventory(cfg)
    assert datetime.fromisoformat(first["snapshot_at"]).utcoffset() is not None
    assert first["uncovered_recognized"] == 1
    assert first["uncovered_empty"] == 1
    assert first["uncovered_error"] == 1
    assert first["uncovered_pending"] == 2
    assert first["eligible_total"] == 7

    with sqlite3.connect(path) as db:
        db.execute("INSERT INTO ocr_file_results VALUES ('missing',10,'ok',1,5)")
    cached = _read_ocr_inventory(cfg)
    assert cached["cached"] and cached["snapshot_at"] == first["snapshot_at"]
    assert cached["uncovered_pending"] == 2
    updated = _read_ocr_inventory(cfg, force=True)
    assert updated["uncovered_pending"] == 1
    assert updated["uncovered_recognized"] == 2
    assert _read_ocr_inventory(cfg)["snapshot_at"] == updated["snapshot_at"]


def test_unavailable_inventory_does_not_turn_into_a_backlog_or_create_a_db(tmp_path):
    with sqlite3.connect(tmp_path / "index_state.db") as db:
        db.execute("CREATE TABLE state_entries(full_path, extension, size_bytes, mtime, stage, status, indexed_stage)")
        db.execute("INSERT INTO state_entries VALUES ('one','.pdf',5,1,'metadata','deferred_ocr','small')")
    path = tmp_path / "missing.db"
    cfg = dict(telemetry_db_path=str(path), qdrant_db_path=str(tmp_path))
    result = _read_ocr_inventory(cfg)
    assert result["telemetry_error"] and not result["found"]
    assert not path.exists()
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE ocr_file_results(path TEXT)")
    assert _read_ocr_inventory(cfg)["telemetry_error"]
