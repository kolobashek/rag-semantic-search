import json
from datetime import datetime
from types import SimpleNamespace

import pytest
from filelock import FileLock

from rag_catalog.cli import scheduled_backup as daily


@pytest.fixture
def config(tmp_path, monkeypatch):
    monkeypatch.setattr(daily.psutil, 'virtual_memory', lambda: SimpleNamespace(available=5 * 2**30))
    monkeypatch.setattr(daily.cloud_drive, '_provider_cycle', lambda *_: pytest.fail('must not start backup'))
    return dict(cloud_drive_backup_dir=str(tmp_path), qdrant_db_path=str(tmp_path), cloud_drive_storage='s3')


def test_only_retry_preflight_deferrals(config, tmp_path, monkeypatch):
    assert daily.run(config, datetime(2026, 12, 14, 3)) == 3
    with FileLock(tmp_path / '.nightly-worker.lock'):
        assert daily.run(config, datetime(2026, 12, 14, 20)) == 3
    with monkeypatch.context() as patch:
        patch.setattr(daily.psutil, 'virtual_memory', lambda: SimpleNamespace(available=4095 * 2**20))
        assert daily.run(config, datetime(2026, 12, 14, 20, 30)) == 3
    assert not list(tmp_path.glob('*.started'))
    calls = []

    def interrupted(cfg, args):
        calls.append((args.workers, args.reserve_gib))
        raise RuntimeError('confidential path')

    monkeypatch.setattr(daily.cloud_drive, '_provider_cycle', interrupted)
    with pytest.raises(RuntimeError):
        daily.run(config, datetime(2026, 12, 14, 21))
    assert daily.run(config, datetime(2026, 12, 14, 21, 30)) == 1
    assert calls == [(1, 100)]
    log = (tmp_path / 'scheduled-backup.jsonl').read_text(encoding='utf-8')
    assert 'confidential' not in log
    assert [json.loads(row)['event'] for row in log.splitlines()] == [
        'outside_window', 'index_busy', 'memory_pressure', 'starting', 'failed', 'attempt_already_started']


@pytest.mark.parametrize('healthy', [False, True])
def test_one_complete_copy_even_when_history_needs_review(config, monkeypatch, healthy):
    now = datetime(2026, 12, 14, 20)
    health = {'status': 'missing'}
    calls = []

    def complete(cfg, args):
        calls.append(args.workers)
        health.update(created_at=now.isoformat(), complete=True, restore_drill_ok=True,
                      status='healthy' if healthy else 'history_incomplete', ok=healthy)
        return 0 if healthy else 2

    monkeypatch.setattr(daily.cloud_drive, '_provider_cycle', complete)
    monkeypatch.setattr(daily.cloud_drive, 'cloud_drive_backup_freshness', lambda _: health)
    assert daily.run(config, now) == (0 if healthy else 2)
    assert daily.run(config, now.replace(minute=30)) == (0 if healthy else 2)
    assert calls == [1]
