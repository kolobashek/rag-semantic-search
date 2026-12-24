import time
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from rag_catalog.core.client_diagnostics import MAX_LOG_BYTES, ClientDiagnosticsDB, clean_log
from rag_catalog.core.cloud_drive.service import CloudDriveService
from rag_catalog.core.user_auth_db import UserAuthDB
from rag_catalog.ui import api


def test_heartbeat_returns_pending_request_without_loading_log(tmp_path, monkeypatch):
    store = ClientDiagnosticsDB.from_config({"cloud_drive_db_path": str(tmp_path / "cloud.db")})
    fields = dict(app_version="1", phase="running", state="UpToDate", last_error="")
    assert store.heartbeat("client", **fields) == ""
    token = store.request("client", "admin")["request_id"]
    monkeypatch.setattr(store, "read", lambda *a: pytest.fail("unexpected full log fetch"))
    assert store.pending_request_id("client") == store.heartbeat("client", **fields) == token
    store.submit("client", "done", request_id=token)
    assert store.pending_request_id("client") == store.heartbeat("client", **fields) == ""


def test_snapshot_bound_redacted_and_overwritten(tmp_path):
    db = ClientDiagnosticsDB(str(tmp_path / 'logs.db'))
    db.submit('pc', 'Bearer secret-123 password=secret-456 code ABCD-1234 https://s/?X-Amz-Signature=secret-789')
    text = db.read('pc')['log_text']
    assert 'secret-' not in text and 'ABCD-1234' not in text
    db.submit('pc', '\u0430' * MAX_LOG_BYTES)
    assert len(db.read('pc')['log_text'].encode()) <= MAX_LOG_BYTES
    db.submit('pc', 'new')
    assert db.read('pc')['log_text'] == 'new'
    assert 'pass' not in clean_log('https://user:pass@host/')


def test_polling_reads_work_while_another_writer_holds_lock(tmp_path):
    cfg = {'cloud_drive_db_path': str(tmp_path / 'cloud.db')}
    store = ClientDiagnosticsDB.from_config(cfg)
    store.submit('pc', 'log')
    store.heartbeat('pc', app_version='test', phase='running', state='UpToDate', last_error='')
    with sqlite3.connect(store.path) as writer:
        writer.execute('BEGIN IMMEDIATE')
        try:
            assert ClientDiagnosticsDB.from_config(cfg) is store
            assert store.read('pc')['log_text'] == 'log'
            assert store.read_health('pc')['fresh']
            assert store.poll_update('pc', 'test') == {}
            assert store.poll_recovery('pc', '') == ''
        finally:
            writer.rollback()


def test_parallel_heartbeat_upload_and_polling(tmp_path):
    cfg = {'cloud_drive_db_path': str(tmp_path / 'cloud.db')}
    store = ClientDiagnosticsDB.from_config(cfg)
    request = store.request('pc', 'admin')['request_id']

    def work(n):
        db = ClientDiagnosticsDB.from_config(cfg)
        db.heartbeat('pc', app_version='test', phase='running', state='UpToDate', last_error='')
        db.submit('pc', 'bounded snapshot ' * 4000, request_id=request)
        assert db.read_health('pc')['fresh']
        assert db.read('pc')['log_text']
        assert db.poll_update('pc', 'test') == {}
        assert db.poll_recovery('pc', '') == ''

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(work, range(40)))
    assert store.read('pc')['request_id'] == ''


def test_pruning_is_throttled_and_reads_do_not_prune(tmp_path, monkeypatch):
    store = ClientDiagnosticsDB(str(tmp_path / 'logs.db'))
    calls = []
    prune = store._prune
    monkeypatch.setattr(store, '_prune', lambda db: (calls.append(1), prune(db)))
    for _ in range(4):
        store.submit('pc', 'log')
        store.heartbeat('pc', app_version='test', phase='running', state='UpToDate', last_error='')
        store.read('pc')
        store.read_health('pc')
    assert len(calls) == 1
    now = time.time()
    monkeypatch.setattr('rag_catalog.core.client_diagnostics.time.time', lambda: now + 15 * 86400)
    assert store.read('pc')['uploaded_at'] == 0
    assert store.read_health('pc')['last_seen_at'] == 0
    assert len(calls) == 1
    store.submit('new', 'fresh')
    assert len(calls) == 2


def test_legacy_journal_migrates_without_losing_pending_requests(tmp_path):
    path = str(tmp_path / 'logs.db')
    request = ClientDiagnosticsDB(path).request('pc', 'admin')['request_id']
    with sqlite3.connect(path) as conn:
        assert conn.execute('PRAGMA journal_mode=DELETE').fetchone()[0] == 'delete'
    store = ClientDiagnosticsDB(path)
    assert store.read('pc')['request_id'] == request
    with sqlite3.connect(path) as conn:
        assert conn.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'


def test_request_is_durable_idempotent_and_acknowledged_only_by_matching_id(tmp_path):
    path = str(tmp_path / 'logs.db')
    db = ClientDiagnosticsDB(path)
    request = db.request('pc', 'admin')
    assert request['request_id']
    assert ClientDiagnosticsDB(path).request('pc', 'admin')['request_id'] == request['request_id']
    db.submit('pc', 'automatic', request_id='stale')
    assert db.read('pc')['request_id'] == request['request_id']
    db.submit('pc', 'fresh', request_id=request['request_id'])
    assert db.read('pc')['request_id'] == ''
    assert db.read('pc')['log_text'] == 'fresh'


def test_retention_prunes_snapshots_and_old_requests(tmp_path, monkeypatch):
    db = ClientDiagnosticsDB(str(tmp_path / 'logs.db'))
    db.submit('pc', 'old')
    db.request('offline', 'admin')
    now = time.time()
    monkeypatch.setattr('rag_catalog.core.client_diagnostics.time.time', lambda: now + 15 * 86400)
    assert db.read('pc')['uploaded_at'] == 0
    assert db.read('offline')['request_id'] == ''


@pytest.fixture
def diagnostic_api(tmp_path, monkeypatch):
    cfg = {'cloud_drive_db_path': str(tmp_path / 'cloud.db'), 'cloud_drive_storage': 'local',
           'cloud_drive_storage_root': str(tmp_path / 'storage'),
           'users_db_path': str(tmp_path / 'users.db'), 'telemetry_db_path': str(tmp_path / 'telemetry.db')}
    users = UserAuthDB(cfg['users_db_path'])
    tokens = {}
    for username, role in [('admin', 'admin'), ('veronika', 'user'), ('other', 'user')]:
        users.admin_create_user(username=username, password='Test-12345678', role=role, status='active')
        tokens[username] = {'Authorization': 'Bearer ' + users.create_session(username=username)}
    service = CloudDriveService.from_config(cfg)
    client_id = service.register_sync_client(username='veronika', device_id='pc-1')['id']
    monkeypatch.setattr(api, 'load_config', lambda: cfg)
    app = FastAPI()
    app.get('/pending')(api.api_client_diagnostics_pending)
    app.post('/heartbeat')(api.api_client_diagnostics_heartbeat)
    app.post('/recovery')(api.api_client_recovery_request)
    app.post('/request')(api.api_client_diagnostics_request)
    app.post('/upload')(api.api_client_diagnostics_upload)
    app.get('/status')(api.api_client_diagnostics_status)
    app.get('/download')(api.api_client_diagnostics_download)
    app.post('/update')(api.api_client_update_request)
    app.get('/update-pending')(api.api_client_update_pending)
    with TestClient(app) as client:
        yield client, tokens, {'client_id': client_id}, cfg


def test_diagnostics_authenticated_round_trip(diagnostic_api):
    client, tokens, params, cfg = diagnostic_api
    assert client.get('/download', params=params, headers=tokens['admin']).status_code == 404
    requested = client.post('/request', params=params, headers=tokens['admin'])
    assert requested.status_code == 200
    pending = client.get('/pending', params=params, headers=tokens['veronika']).json()
    assert pending['request_id'] == requested.json()['request_id']
    response = client.post('/upload', params=params, headers=tokens['veronika'], json={
        'request_id': pending['request_id'], 'app_version': '0.6.3',
        'log_text': 'ERROR hydration\nBearer private-token', 'username': 'admin'})
    assert response.status_code == 200
    status = client.get('/status', params=params, headers=tokens['admin']).json()
    assert status['request_id'] == '' and status['uploaded_at'] > 0
    assert 'log_text' not in status
    response = client.get('/download', params=params, headers=tokens['admin'])
    assert response.status_code == 200
    assert 'hydration' in response.text and 'private-token' not in response.text
    assert response.headers['cache-control'] == 'no-store'


def test_diagnostics_acl_and_body_limits(diagnostic_api):
    client, tokens, params, cfg = diagnostic_api
    for endpoint, method in [('/request', 'post'), ('/status', 'get'), ('/download', 'get')]:
        assert getattr(client, method)(endpoint, params=params, headers=tokens['veronika']).status_code == 403
        assert getattr(client, method)(endpoint, params=params).status_code == 401
    assert client.get('/pending', params=params, headers=tokens['other']).status_code == 403
    assert client.post('/upload', params=params, headers=tokens['other'], json={'log_text': 'bad'}).status_code == 403
    assert client.post('/upload', params=params, headers=tokens['veronika'],
                       json={'log_text': 'x' * (MAX_LOG_BYTES + 1)}).status_code == 413
    assert client.post('/upload', params=params, headers=tokens['veronika'],
                       content=b'x' * (1024 * 1024 + 1)).status_code == 413
    for payload in [[], {'log_text': []}, {'log_text': None}]:
        assert client.post('/upload', params=params, headers=tokens['veronika'], json=payload).status_code == 400
    assert client.get('/status', params={'client_id': 'missing'}, headers=tokens['admin']).status_code == 404


def test_remote_update_owner_and_admin_only(diagnostic_api):
    client, tokens, params, cfg = diagnostic_api
    assert client.post('/update', params=params).status_code == 401
    assert client.post('/update', params=params, headers=tokens['veronika']).status_code == 403
    assert client.get('/update-pending', params=params, headers=tokens['other']).status_code == 403
    assert client.get('/update-pending', params=params, headers=tokens['admin']).status_code == 403
    result = client.post('/update', params=params, headers=tokens['admin'])
    assert result.status_code == 200
    assert result.json()['target_version'] == api._CLOUD_FILES_VERSION
    query = {**params, 'app_version': '0.6.3'}
    assert client.get('/update-pending', params=query, headers=tokens['veronika']).json()['requested']
    query['app_version'] = api._CLOUD_FILES_VERSION
    assert not client.get('/update-pending', params=query, headers=tokens['veronika']).json()['requested']
    assert ClientDiagnosticsDB.from_config(cfg).read_update(params['client_id'])['completed_at'] > 0


def test_update_request_survives_restart_and_invalid_version(tmp_path):
    path = str(tmp_path / 'logs.db')
    ClientDiagnosticsDB(path).request_update('pc', 'admin', '0.6.4')
    db = ClientDiagnosticsDB(path)
    assert not db.poll_update('pc', 'invalid')['completed_at']
    assert not db.poll_update('pc', '0.6.3')['completed_at']
    assert db.poll_update('pc', '0.6.5')['completed_at']
    assert db.poll_update('pc', '0.6.3')['reported_version'] == '0.6.3'


def test_health_freshness_is_independent_of_log_and_request(tmp_path, monkeypatch):
    db = ClientDiagnosticsDB(str(tmp_path / 'health.db'))
    assert not db.read_health('pc')['fresh']
    request = db.request('pc', 'admin')
    db.heartbeat('pc', app_version='0.6.6', phase='failed', state='Error', last_error='Bearer private-token')
    assert db.read_health('pc')['fresh']
    assert 'private-token' not in db.read_health('pc')['last_error']
    assert db.read('pc')['uploaded_at'] == 0
    assert db.read('pc')['request_id'] == request['request_id']
    now = time.time()
    monkeypatch.setattr('rag_catalog.core.client_diagnostics.time.time', lambda: now + 91)
    row = db.read_health('pc')
    assert not row['fresh'] and row['phase'] == 'failed'
    monkeypatch.setattr('rag_catalog.core.client_diagnostics.time.time', lambda: now + 15 * 86400)
    assert not db.read_health('pc')['last_seen_at']


def test_heartbeat_reports_registration_failure_without_new_registration(diagnostic_api):
    client, tokens, params, cfg = diagnostic_api
    payload = dict(app_version='0.6.6', phase='failed', state='Error', last_error='Registration HTTP 502')
    request = client.post('/request', params=params, headers=tokens['admin']).json()
    response = client.post('/heartbeat', params=params, headers=tokens['veronika'], json=payload)
    assert response.status_code == 200 and response.json()['request_id'] == request['request_id']
    health = client.get('/status', params=params, headers=tokens['admin']).json()['health']
    assert health['fresh'] and health['state'] == 'Error' and health['app_version'] == '0.6.6'
    assert health['last_error'] == payload['last_error']
    for headers, expected in [({}, 401), (tokens['other'], 403), (tokens['admin'], 403)]:
        assert client.post('/heartbeat', params=params, headers=headers, json=payload).status_code == expected
    assert client.post('/heartbeat', params={'client_id': 'missing'}, headers=tokens['veronika'], json=payload).status_code == 404
    assert client.post('/heartbeat', params=params, headers=tokens['veronika'], content=b'x' * 8193).status_code == 413
    for bad in [[], {}, {**payload, 'state': []}, {**payload, 'phase': 'fake'}, {**payload, 'state': 'fake'}]:
        assert client.post('/heartbeat', params=params, headers=tokens['veronika'], json=bad).status_code == 400


def test_sqlite_writer_lock_does_not_stall_ping(diagnostic_api, monkeypatch):
    client, tokens, params, cfg = diagnostic_api
    client.app.get('/ping')(api.api_ping)
    store = ClientDiagnosticsDB.from_config(cfg)
    entered = threading.Event()
    original = ClientDiagnosticsDB.from_config

    def signal(cfg):
        entered.set()
        return original(cfg)

    monkeypatch.setattr(ClientDiagnosticsDB, 'from_config', signal)
    with sqlite3.connect(store.path) as lock, ThreadPoolExecutor(max_workers=1) as pool:
        lock.execute('BEGIN IMMEDIATE')
        pending = pool.submit(client.post, '/heartbeat', params=params, headers=tokens['veronika'],
                              json=dict(app_version='test', phase='running', state='UpToDate', last_error=''))
        try:
            assert entered.wait(3)
            start = time.perf_counter()
            assert client.get('/ping').json()['ok'] is True
            assert time.perf_counter() - start < 1
            assert not pending.done()
        finally:
            lock.rollback()
        assert pending.result(timeout=5).status_code == 200


def test_recovery_requires_admin_and_exact_ack(diagnostic_api):
    client, tokens, params, cfg = diagnostic_api
    assert client.post('/recovery', params=params).status_code == 401
    assert client.post('/recovery', params=params, headers=tokens['veronika']).status_code == 403
    request = client.post('/recovery', params=params, headers=tokens['admin']).json()
    assert client.post('/recovery', params=params, headers=tokens['admin']).json()['request_id'] == request['request_id']
    payload = dict(app_version='0.6.7', phase='failed', state='Error', last_error='old root corrupt')
    assert client.post('/heartbeat', params=params, headers=tokens['other'], json=payload).status_code == 403
    assert client.post('/heartbeat', params=params, headers=tokens['veronika'], json={**payload, 'root_key': '../escape'}).status_code == 400
    pending = client.post('/heartbeat', params=params, headers=tokens['veronika'], json=payload).json()
    assert pending['recovery_request_id'] == request['request_id']
    payload['root_key'] = '0' * 32
    assert client.post('/heartbeat', params=params, headers=tokens['veronika'], json=payload).json()['recovery_request_id']
    payload['root_key'] = request['request_id']
    assert not client.post('/heartbeat', params=params, headers=tokens['veronika'], json=payload).json()['recovery_request_id']
    status = client.get('/status', params=params, headers=tokens['admin']).json()
    assert status['recovery']['switched_at'] > 0
    assert status['health']['state'] == 'Error'  # Root switch is not a successful sync.


def test_recovery_command_expires_and_survives_restart(tmp_path, monkeypatch):
    path = str(tmp_path / 'recovery.db')
    request = ClientDiagnosticsDB(path).request_recovery('pc', 'admin')
    store = ClientDiagnosticsDB(path)
    assert store.poll_recovery('pc', '') == request['request_id']
    now = time.time()
    monkeypatch.setattr('rag_catalog.core.client_diagnostics.time.time', lambda: now + 86401)
    assert not store.poll_recovery('pc', '')
    assert store.request_recovery('pc', 'admin')['request_id'] != request['request_id']
