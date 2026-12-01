import hashlib
from types import SimpleNamespace

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from rag_catalog.ui import api


def test_stable_manifest_and_scoped_pilot(monkeypatch, tmp_path):
    payload = b'isolated client test'
    (tmp_path / 'RagCloudFiles.exe').write_bytes(payload)
    (tmp_path / 'RagCloudFiles.exe.sha256').write_text(hashlib.sha256(payload).hexdigest())
    row = {'target_version': api._PILOT_VERSION, 'completed_at': 0}
    store = SimpleNamespace(poll_update=lambda cid, _: row if cid == 'target' else {},
                            read_update=lambda cid: row if cid == 'target' else {})
    monkeypatch.setattr(api, '_PILOT_DIRECTORY', tmp_path)
    monkeypatch.setattr(api, 'load_config', lambda: {})
    monkeypatch.setattr(api.ClientDiagnosticsDB, 'from_config', lambda _: store)
    monkeypatch.setattr(api, '_require_cloud_drive_api_user', lambda *a, **k: {})

    def authorize(cfg, auth, cid, **kwargs):
        if cid == 'target' and auth != 'Bearer target-test':
            raise HTTPException(403)

    monkeypatch.setattr(api, '_diagnostics_access', authorize)
    app = FastAPI()
    app.get('/api/pending')(api.api_client_update_pending)
    app.get('/api/version')(api.api_sync_client_version)
    app.get('/api/download')(api.api_cloud_drive_sync_client_download)
    with TestClient(app, base_url='https://testserver') as client:
        target = {'Authorization': 'Bearer target-test'}
        other = {'Authorization': 'Bearer other-test'}
        assert client.get('/api/version').json()['cloud_files_channel'] == 'stable'
        assert client.get('/api/pending?client_id=target', headers=other).status_code == 403
        assert client.get('/api/pending?client_id=other', headers=other).json()['requested'] is False
        assert client.get('/api/download?format=pilot-exe', headers=other).status_code == 404
        assert client.get('/api/pending?client_id=target', headers=target).json()['requested']
        manifest = client.get('/api/version', headers=target)
        assert 'no-store' in manifest.headers['cache-control']
        assert manifest.json()['cloud_files_version'] == api._PILOT_VERSION
        assert manifest.json()['cloud_files_sha256'] == hashlib.sha256(payload).hexdigest()
        assert client.get('/api/download?format=pilot-exe', headers=target).content == payload
        assert client.get('/api/version', headers=other).json()['cloud_files_channel'] == 'stable'
        assert client.get('/api/download?format=pilot-exe', headers=other).status_code == 404
        row['completed_at'] = 1
        assert client.get('/api/version', headers=target).json()['cloud_files_channel'] == 'stable'
        assert client.get('/api/download?format=pilot-exe', headers=target).status_code == 404
