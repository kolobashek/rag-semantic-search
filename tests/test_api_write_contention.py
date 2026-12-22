import json
import sqlite3
import threading
from types import SimpleNamespace

from fastapi.testclient import TestClient

from rag_catalog.core.cloud_drive.shared_folders import SharedWriteBusy
from rag_catalog.core import telemetry_db
from rag_catalog.ui import api


def test_folder_write_contention_is_retryable(monkeypatch):
    def busy(**kwargs):
        raise SharedWriteBusy()

    monkeypatch.setattr(api, 'load_config', lambda: {})
    monkeypatch.setattr(api, '_require_cloud_drive_api_user', lambda *a, **k: {'username': 'test'})
    monkeypatch.setattr(api.CloudDriveService, 'from_config', lambda cfg: SimpleNamespace(create_folder=busy))
    result = TestClient(api.app).post('/api/cloud-drive/folders', params={'name': 'example'},
                                      headers={'Authorization': 'Bearer test'})
    assert result.status_code == 503
    assert result.headers['retry-after'] == '5'
    assert result.headers['X-Correlation-ID']


def test_slow_audit_does_not_block_poll_and_preserves_correlation(tmp_path):
    path = str(tmp_path / 'telemetry.db')
    cfg = {'telemetry_db_path': path}
    db = api.cached_database(api.TelemetryDB, path)
    returned = threading.Event()

    def request():
        token = api._CORRELATION_ID.set('sync-poll-test')
        try:
            for action in ('changes', 'sync_heartbeat'):
                api._audit_cloud_drive_api_event(cfg, {'username': 'Alice'}, action, details={'count': 2})
            returned.set()
        finally:
            api._CORRELATION_ID.reset(token)

    with db._lock:
        thread = threading.Thread(target=request)
        thread.start()
        assert returned.wait(2), 'a successful poll waited for the SQLite writer'
    thread.join(2)
    telemetry_db._poll_writer.submit(lambda: None).result(timeout=5)
    with sqlite3.connect(path) as con:
        rows = con.execute('SELECT username,action,ok,details_json FROM app_events ORDER BY id').fetchall()
    assert [row[:3] for row in rows] == [('alice', 'changes', 1), ('alice', 'sync_heartbeat', 1)]
    assert all(json.loads(row[3]) == {'count': 2, 'correlation_id': 'sync-poll-test'} for row in rows)


def test_failed_polls_and_writes_still_use_immediate_audit(monkeypatch):
    seen = []
    db = SimpleNamespace(log_app_event=lambda **kw: seen.append((kw['action'], kw['ok'])))
    monkeypatch.setattr(api, 'cached_database', lambda *args: db)
    for action, ok in [('changes', False), ('sync_heartbeat', False), ('upload', True), ('permissions_grant', True)]:
        api._audit_cloud_drive_api_event({'telemetry_db_path': 'unused'}, {}, action, ok=ok)
    assert seen == [('changes', False), ('sync_heartbeat', False), ('upload', True), ('permissions_grant', True)]
