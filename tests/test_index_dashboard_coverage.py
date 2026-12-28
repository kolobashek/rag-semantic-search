"""Coverage and zero-byte counts from the read-only dashboard snapshot."""

import sqlite3

from rag_catalog.core.index_state_db import IndexStateDB
from rag_catalog.ui.helpers import _read_index_stats


def test_dashboard_matches_coverage_report_with_one_entry_scan(tmp_path, monkeypatch):
    path = tmp_path / "index_state.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE state_entries(extension, size_bytes, stage, status, indexed_stage DEFAULT '')")
        db.executemany("INSERT INTO state_entries(extension, size_bytes, stage, status) VALUES (?,?,?,?)", [
            (".pdf", 0, "content", "ok"), (".pdf", 45, "partial", ""),
            (".pdf", 12, "partial", "error"), (".jpg", 11, "metadata", "deferred_ocr"),
            (".jpg", 0, "empty", "unreadable"), (".jpg", 45, "empty", "unreadable"),
            (".txt", 0, "content", "error"), ("", 0, "metadata", ""),
            (".txt", 0, "error", "error"), (".txt", 9, "error", "error"),
        ])
    report = IndexStateDB(str(path), read_only=True).coverage_summary(top_folders=0)
    queries = []
    connect = IndexStateDB._connect

    def trace(self):
        assert self._read_only
        conn = connect(self)
        conn.set_trace_callback(queries.append)
        return conn

    monkeypatch.setattr(IndexStateDB, "_connect", trace)
    stats = _read_index_stats({"qdrant_db_path": str(tmp_path)})
    assert len([q for q in queries if "FROM state_entries" in q]) == 1
    assert stats["total"] == report["total"] == 10
    assert stats["covered_by_stage"] == {"content": 1, "partial": 1}
    assert stats["uncovered_by_status"] == report["uncovered_by_status"] == {
        "error": 4, "unreadable": 2, "deferred_ocr": 1, "ok": 1,
    }
    assert stats["uncovered_by_extension"] == report["uncovered_by_extension"] == {
        ".pdf": 1, ".txt": 3, ".jpg": 3, "(без расширения)": 1,
    }
    assert stats["zero_bytes_by_status"] == {"error": 2, "ok": 1, "unreadable": 1}
    assert stats["unreadable_zero_bytes"] == 1
    assert stats["total_size_bytes"] == 122
    assert stats["by_ext_size"] == {".jpg": 56, ".pdf": 57, ".txt": 9, "(без расширения)": 0}
    assert list(stats["by_ext"]) == [".jpg", ".pdf", ".txt", "(без расширения)"]


def test_dashboard_legacy_snapshot_without_status_stays_unchanged(tmp_path):
    path = tmp_path / "index_state.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE state_entries(extension, size_bytes, stage)")
        db.executemany("INSERT INTO state_entries VALUES (?,?,?)", [
            (".pdf", 0, "partial"), (".txt", 2, "content"), ("", 0, ""), (".txt", 3, "metadata"),
        ])
    before = path.read_bytes()
    stats = _read_index_stats({"qdrant_db_path": str(tmp_path)})
    assert path.read_bytes() == before
    assert stats["covered_by_stage"] == {"partial": 1, "content": 1}
    assert stats["by_stage"] == {"metadata": 2, "partial": 1, "content": 1}
    assert stats["uncovered_by_status"] == {"ok": 2}
    assert stats["uncovered_by_extension"] == {".txt": 1, "(без расширения)": 1}
    assert stats["zero_bytes_by_status"] == {"ok": 1}
    assert stats["unreadable_zero_bytes"] == 0


def test_missing_or_empty_dashboard_has_no_uncovered_files(tmp_path):
    cfg = {"qdrant_db_path": str(tmp_path)}
    missing = _read_index_stats(cfg)
    assert not missing["found"]
    assert not (tmp_path / "index_state.db").exists()
    with sqlite3.connect(tmp_path / "index_state.db") as db:
        db.execute("CREATE TABLE state_entries(extension, size_bytes, stage, status)")
    empty = _read_index_stats(cfg)
    assert empty["found"]
    for stats in (missing, empty):
        assert stats["uncovered_by_status"] == stats["uncovered_by_extension"] == stats["zero_bytes_by_status"] == {}
