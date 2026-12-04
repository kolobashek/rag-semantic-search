from types import SimpleNamespace

from fastapi.testclient import TestClient

from rag_catalog.core.cloud_drive.shared_folders import SharedWriteBusy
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
