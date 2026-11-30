import asyncio
from types import SimpleNamespace

import pytest


def test_wakeup_delivery_rechecks_identity_and_acl(monkeypatch):
    from rag_catalog.core.cloud_drive import scan_arrivals as fast
    from rag_catalog.ui import api
    bus = fast.Arrivals()
    monkeypatch.setattr(fast, 'arrivals', bus)
    monkeypatch.setattr(api, 'load_config', lambda: {'cloud_drive_shared_folders': [{'path': 'Сканы'}]})
    calls = []
    def user(cfg, authorization):
        calls.append(authorization)
        return {'username': 'reader'}
    monkeypatch.setattr(api, '_require_cloud_drive_api_user', user)
    monkeypatch.setattr(api.CloudDriveService, 'from_config', lambda cfg: object())
    async def disconnected():
        return True
    req = SimpleNamespace(is_disconnected=disconnected)
    since, _ = bus.read(0)
    bus.publish('Сканы/scan.pdf')
    for allowed in (False, True):
        paths = []
        def access(cfg, who, path, **kw):
            paths.append(path)
            return allowed
        monkeypatch.setattr(api, '_cloud_drive_path_allowed', access)
        result = asyncio.run(api.api_scan_wakeup(req, since, 'test'))
        assert result['refresh'] is allowed and result['cursor'] > since
        assert set(result) == {'refresh', 'cursor'} and paths == ['Сканы/scan.pdf']
        assert not api._scan_waiters
    assert calls == ['test'] * 4
