import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from rag_catalog.core.index_handoff import external_index_status


@pytest.fixture
def job(tmp_path):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    started = (now - timedelta(hours=2)).isoformat()
    end = (now - timedelta(minutes=15)).isoformat()
    cfg = {"collection_name": "test", "catalog_path": "O:/shared"}
    path = tmp_path / "external.json"
    db = tmp_path / "test.sqlite"
    report = tmp_path / "progress.json"
    path.write_text(json.dumps({**cfg, "started": started, "expires": (now + timedelta(days=1)).isoformat(),
                                "progress": str(report), "telemetry": str(db)}), encoding="utf-8")
    report.write_text(json.dumps({"started": started, "time": now.isoformat(), "state": "working",
                                  "kind": "precache", "quickComplete": True,
                                  "totals": {"completed": 7, "errors": 0}}), encoding="utf-8")
    with sqlite3.connect(db) as con:
        con.executescript("""
            CREATE TABLE index_runs(run_id,ts_started,ts_finished,total_files,collection_name,catalog_path,note,status,error_files);
            CREATE TABLE index_stage_progress(run_id,stage,status,ts_finished,error_files,processed_files,total_files);
        """)
        con.execute("INSERT INTO index_runs VALUES(1,?,?,105,'test','O:/shared','stage=nightly_quick | ok','completed',0)",
                    (started, end))
        con.executemany("INSERT INTO index_stage_progress VALUES(1,?,'completed',?,0,10,10)",
                        [("metadata", end), ("small", end)])
    con.close()
    return cfg, path, db, report, now


def test_separate_window_cannot_change_regular_scheduler(job):
    cfg, path, db, report, now = job
    before = db.read_bytes()
    chip, text = external_index_status(cfg, path, now=now)
    assert "подготовка текста" in chip and "записей каталога: 105" in text
    assert "завершено запусков: 7" in text and "O:/shared" not in text
    stale, _ = external_index_status(cfg, path, now=now + timedelta(minutes=4))
    assert "нет свежего отчёта" in stale and "подготовка текста" not in stale
    assert external_index_status(cfg, path, now=now + timedelta(days=1)) == ("", "")
    assert external_index_status({**cfg, "collection_name": "other"}, path, now=now) == ("", "")
    assert external_index_status({**cfg, "catalog_path": "other"}, path, now=now) == ("", "")
    assert db.read_bytes() == before


@pytest.mark.parametrize("sql", [
    "UPDATE index_runs SET status='failed'",
    "UPDATE index_runs SET collection_name='other'",
    "UPDATE index_runs SET error_files=1",
    "UPDATE index_runs SET note='ok'",
    "UPDATE index_runs SET ts_started='2001-01-01T10:00:00+00:00'",
    "UPDATE index_stage_progress SET processed_files=9 WHERE stage='small'",
    "UPDATE index_stage_progress SET status='running' WHERE stage='metadata'",
])
def test_external_success_requires_same_run_and_both_phases(job, sql):
    cfg, path, db, _, now = job
    with sqlite3.connect(db) as con:
        con.execute(sql)
    con.close()
    _, text = external_index_status(cfg, path, now=now)
    assert "не подтверждён" in text and "105" not in text


def test_external_locked_db_and_stale_or_corrupt_report(job):
    cfg, path, db, report, now = job
    with sqlite3.connect(db) as con:
        con.execute("BEGIN EXCLUSIVE")
        assert "не подтверждён" in external_index_status(cfg, path, now=now)[1]
    con.close()
    data = json.loads(report.read_text(encoding="utf-8"))
    data.update(state="finished", reason="secret", error="secret")
    report.write_text(json.dumps(data), encoding="utf-8")
    chip, text = external_index_status(cfg, path, now=now)
    assert not chip and "окно завершено" in text and "secret" not in text
    for bad in ["{", "[]", "x" * 70000, json.dumps({**data, "started": now.isoformat()})]:
        report.write_text(bad, encoding="utf-8")
        assert "Нет достоверного" in external_index_status(cfg, path, now=now)[1]
    assert external_index_status(cfg, path.with_name("absent.json"), now=now) == ("", "")
