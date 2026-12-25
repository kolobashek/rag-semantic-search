import asyncio
from types import SimpleNamespace


def test_scans_between_polls_are_delivered_once_in_the_same_clock_tick(monkeypatch):
    from rag_catalog.core.cloud_drive import scan_arrivals as fast

    monkeypatch.setattr(fast, 'time', SimpleNamespace(monotonic_ns=lambda: 12345))
    bus = fast.Arrivals()
    before = bus.cursor()
    bus.publish('Сканы/1.pdf')
    first, paths = bus.read(before)
    assert first > before and paths == ['Сканы/1.pdf']
    bus.publish('Сканы/2.pdf')
    second, paths = bus.read(first)
    assert second > first and paths == ['Сканы/2.pdf']
    assert bus.cursor() == second
    assert bus.read(second) == (second, [])


def test_wakeup_delivery_rechecks_identity_and_acl(monkeypatch):
    from rag_catalog.core.cloud_drive import scan_arrivals as fast
    from rag_catalog.ui import api
    bus = fast.Arrivals()
    monkeypatch.setattr(fast, 'arrivals', bus)
    monkeypatch.setattr(api, 'load_config', lambda: {'cloud_drive_shared_folders': [{'path': 'Сканы'}]})
    calls = []
    def user(cfg, *, authorization, ensure_home):
        assert ensure_home is False
        calls.append(authorization)
        return {'username': 'reader', 'revision': len(calls)}
    monkeypatch.setattr(api, '_require_cloud_drive_api_user', user)
    monkeypatch.setattr(api.CloudDriveService, 'from_config', lambda cfg: object())
    async def disconnected():
        return True
    req = SimpleNamespace(is_disconnected=disconnected)
    since, _ = bus.read(0)
    bus.publish('Сканы/scan.pdf')
    for allowed in (False, True):
        paths = []
        delivery_revision = len(calls) + 2
        def access(cfg, who, path, **kw):
            # Use the refreshed identity at delivery, even after an ACL change.
            assert who['revision'] == delivery_revision
            paths.append(path)
            return allowed
        monkeypatch.setattr(api, '_cloud_drive_path_allowed', access)
        result = asyncio.run(api.api_scan_wakeup(req, since, 'test'))
        assert result['refresh'] is allowed and result['cursor'] > since
        assert set(result) == {'refresh', 'cursor'} and paths == ['Сканы/scan.pdf']
        assert not api._scan_waiters
    assert calls == ['test'] * 4
