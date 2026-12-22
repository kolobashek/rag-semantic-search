from __future__ import annotations

import hashlib
import io
import json
import sqlite3
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from rag_catalog.cli import cloud_drive
from rag_catalog.core.cloud_drive.operations import cloud_drive_backup_freshness
from rag_catalog.core.cloud_drive.registry import CloudDriveRegistryDB


def test_cloud_drive_cli_init_and_stats(tmp_path: Path, monkeypatch) -> None:
    config_path = tmp_path / 'config.json'
    config_path.write_text(json.dumps({'qdrant_db_path': str(tmp_path / 'state')}, ensure_ascii=False), encoding='utf-8')
    monkeypatch.setattr(cloud_drive, 'load_config', lambda: json.loads(config_path.read_text(encoding='utf-8')))
    monkeypatch.setattr(cloud_drive, 'save_config', lambda cfg: config_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding='utf-8'))

    rc = cloud_drive.main(['init', '--enable'])
    assert rc == 0

    cfg = json.loads(config_path.read_text(encoding='utf-8'))
    assert cfg['cloud_drive_enabled'] is True
    assert cfg['cloud_drive_db_path'].endswith('cloud_drive.db')

    rc = cloud_drive.main(['stats'])
    assert rc == 0


def test_cloud_drive_cli_bootstrap(tmp_path: Path, monkeypatch) -> None:
    catalog = tmp_path / 'catalog'
    catalog.mkdir()
    (catalog / 'hello.txt').write_text('hello', encoding='utf-8')
    config = {
        'catalog_path': str(catalog),
        'qdrant_db_path': str(tmp_path / 'state'),
        'cloud_drive_db_path': str(tmp_path / 'state' / 'cloud_drive.db'),
        'cloud_drive_storage': 'local',
        'cloud_drive_storage_root': str(tmp_path / 'state' / 'storage'),
    }
    monkeypatch.setattr(cloud_drive, 'load_config', lambda: dict(config))
    monkeypatch.setattr(cloud_drive, 'save_config', lambda cfg: None)

    rc = cloud_drive.main(['bootstrap', '--import-files'])
    assert rc == 0
    registry = CloudDriveRegistryDB(str(tmp_path / 'state' / 'cloud_drive.db'))
    row = registry.get_file_by_path('hello.txt')
    assert row is not None
    assert row.storage_key.startswith('objects/sha256/')
    assert (tmp_path / 'state' / 'storage' / row.storage_key).exists()


def test_cloud_drive_cli_compact_versions(tmp_path: Path, monkeypatch) -> None:
    state_dir = tmp_path / 'state'
    config = {
        'qdrant_db_path': str(state_dir),
        'cloud_drive_db_path': str(state_dir / 'cloud_drive.db'),
        'cloud_drive_storage': 'local',
        'cloud_drive_storage_root': str(state_dir / 'storage'),
    }
    monkeypatch.setattr(cloud_drive, 'load_config', lambda: dict(config))
    monkeypatch.setattr(cloud_drive, 'save_config', lambda cfg: None)
    registry = CloudDriveRegistryDB(str(state_dir / 'cloud_drive.db'))
    root = registry.ensure_root_folder(root_name='root')
    file_row = registry.upsert_file(
        folder_id=root.id,
        path='hello.txt',
        name='hello.txt',
        storage_key='objects/sha256/aa/bb/aabb.txt',
        mime_type='text/plain',
        size_bytes=5,
        checksum='aabb',
    )
    with registry._connect() as conn:
        conn.execute(
            """
            INSERT INTO cloud_file_versions (id, file_id, storage_key, checksum, size_bytes, source_path, created_by, created_at)
            VALUES ('duplicate-version', ?, ?, ?, ?, '', '', '2026-05-13T00:00:00+00:00')
            """,
            (file_row.id, file_row.storage_key, file_row.checksum, file_row.size_bytes),
        )

    rc = cloud_drive.main(['compact-versions'])

    assert rc == 0
    assert len(registry.list_file_versions(path='hello.txt')) == 1


def test_cloud_drive_cli_backup_and_restore_to_target_dir(tmp_path: Path, monkeypatch) -> None:
    state_dir = tmp_path / 'state'
    state_dir.mkdir()
    db_path = state_dir / 'cloud_drive.db'
    registry = CloudDriveRegistryDB(str(db_path))
    root = registry.ensure_root_folder(root_name='root')
    checksum = '2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824'
    registry.upsert_file(
        folder_id=root.id,
        path='hello.txt',
        name='hello.txt',
        storage_key='objects/sha256/aa/bb/aabb.txt',
        mime_type='text/plain',
        size_bytes=5,
        checksum=checksum,
    )
    object_path = state_dir / 'storage' / 'objects' / 'sha256' / 'aa' / 'bb' / 'aabb.txt'
    object_path.parent.mkdir(parents=True)
    object_path.write_text('hello', encoding='utf-8')
    config = {
        'qdrant_db_path': str(state_dir),
        'cloud_drive_db_path': str(db_path),
        'cloud_drive_storage': 'local',
        'cloud_drive_storage_root': str(state_dir / 'storage'),
        'telegram_bot_token': 'must-not-leak',
    }
    monkeypatch.setattr(cloud_drive, 'load_config', lambda: dict(config))
    monkeypatch.setattr(cloud_drive, 'save_config', lambda cfg: None)
    backup_path = tmp_path / 'backup.zip'

    rc = cloud_drive.main(['backup', '--output', str(backup_path)])

    assert rc == 0
    with zipfile.ZipFile(backup_path) as zf:
        names = set(zf.namelist())
        assert 'manifest.json' in names
        assert 'config.snapshot.json' in names
        assert 'files/cloud_drive_db.db' in names
        assert 'storage/objects/sha256/aa/bb/aabb.txt' in names
        manifest = json.loads(zf.read('manifest.json'))
        assert manifest['version'] == 2
        assert manifest['storage_files'][0]['sha256'] == checksum
        snapshot = json.loads(zf.read('config.snapshot.json'))
        assert snapshot['telegram_bot_token'] == '[REDACTED]'
        assert 'must-not-leak' not in str(snapshot)

    assert cloud_drive.main(['verify-backup', str(backup_path)]) == 0
    assert cloud_drive.main(
        ['preflight', '--mode', 'upgrade', '--backup-dir', str(tmp_path), '--min-free-gb', '0']
    ) == 0

    restore_dir = tmp_path / 'restore'
    rc = cloud_drive.main(['restore', str(backup_path), '--target-dir', str(restore_dir)])

    assert rc == 0
    restored = CloudDriveRegistryDB(str(restore_dir / 'cloud_drive.db'))
    assert restored.get_file_by_path('hello.txt') is not None
    assert (restore_dir / 'cloud_storage' / 'objects' / 'sha256' / 'aa' / 'bb' / 'aabb.txt').read_text() == 'hello'

    drill_dir = tmp_path / 'drill'
    assert cloud_drive.main(['restore-drill', str(backup_path), '--target-dir', str(drill_dir)]) == 0
    assert (drill_dir / 'cloud_drive.db').is_file()
    drill_artifact = Path(f'{backup_path}.restore-drill.json')
    assert json.loads(drill_artifact.read_text(encoding='utf-8'))['ok'] is True


def test_cloud_drive_cli_fresh_install_preflight_accepts_empty_target(tmp_path: Path, monkeypatch) -> None:
    config = {
        'qdrant_db_path': str(tmp_path / 'new-state'),
        'cloud_drive_db_path': str(tmp_path / 'new-state' / 'cloud_drive.db'),
        'cloud_drive_storage': 'local',
        'cloud_drive_storage_root': str(tmp_path / 'new-state' / 'storage'),
    }
    monkeypatch.setattr(cloud_drive, 'load_config', lambda: dict(config))

    rc = cloud_drive.main(['preflight', '--mode', 'fresh-install', '--min-free-gb', '0'])

    assert rc == 0
    assert not Path(config['cloud_drive_db_path']).exists()


@pytest.mark.parametrize('lock_name', ['.nightly-worker.lock', 'rag_telemetry.db.scheduler.lock'])
def test_snapshot_defers_during_index(tmp_path, lock_name, monkeypatch):
    from filelock import FileLock

    window = cloud_drive._index_backup_window
    def short_window(cfg, *, scheduler_timeout):
        assert scheduler_timeout == 60
        return window(cfg, scheduler_timeout=0)

    monkeypatch.setattr(cloud_drive, '_index_backup_window', short_window)
    with FileLock(tmp_path / lock_name):
        with pytest.raises(SystemExit, match='отложено'):
            cloud_drive._snapshot_provider_state({'qdrant_db_path': str(tmp_path)}, 'telemetry_db',
                                                 tmp_path / 'rag_telemetry.db', tmp_path / 'snapshot.db')
    assert not (tmp_path / 'snapshot.db').exists()


@pytest.mark.parametrize('lock_name', ['.nightly-worker.lock', 'outside.db.scheduler.lock'])
def test_busy_index_defers_cycle_before_accessing_objects(tmp_path, monkeypatch, lock_name):
    from filelock import FileLock

    telemetry = tmp_path / 'outside.db'
    telemetry.touch()
    cfg = dict(cloud_drive_backup_dir=str(tmp_path), qdrant_db_path=str(tmp_path),
               telemetry_db_path=str(telemetry))
    monkeypatch.setattr(cloud_drive, 'load_config', lambda: cfg)
    monkeypatch.setattr(cloud_drive, 'resolve_storage_adapter', lambda *_: pytest.fail('unexpected storage IO'))
    monkeypatch.setattr(cloud_drive, '_verified_base', lambda *_: pytest.fail('unexpected backup IO'))
    with FileLock(tmp_path / lock_name):
        with pytest.raises(SystemExit, match='отложено'):
            cloud_drive.main(['provider-cycle'])
    assert not list(tmp_path.glob('s3-provider-*'))


def test_snapshot_releases_index_before_hash_and_integrity_check(tmp_path, monkeypatch):
    from filelock import FileLock, Timeout

    source = tmp_path / 'rag_telemetry.db'
    target = tmp_path / 'copy.db'
    with sqlite3.connect(source) as db:
        db.execute('CREATE TABLE events (id INTEGER PRIMARY KEY)')
    lock = FileLock(tmp_path / '.nightly-worker.lock', timeout=0)
    copy = cloud_drive._copy_sqlite
    verify = cloud_drive._check_sqlite_copy
    events = []

    def copy_locked(src, dst):
        with pytest.raises(Timeout):
            lock.acquire()
        copy(src, dst)
        events.append('copied')

    def check_released(path):
        with lock:
            verify(path)
        events.append('checked')

    monkeypatch.setattr(cloud_drive, '_copy_sqlite', copy_locked)
    monkeypatch.setattr(cloud_drive, '_check_sqlite_copy', check_released)
    entry = cloud_drive._snapshot_provider_state({'qdrant_db_path': str(tmp_path)}, 'telemetry_db', source, target)
    assert events == ['copied', 'checked']
    assert entry['sha256'] == hashlib.sha256(target.read_bytes()).hexdigest()


def test_snapshot_download_checks_stream_length(tmp_path):
    storage = object.__new__(cloud_drive.S3StorageAdapter)
    storage.bucket = 'demo'
    storage._client = SimpleNamespace(get_object=lambda **_: {'ContentLength': 3, 'Body': io.BytesIO(b'abc')})
    assert storage.download_snapshot_object('key', tmp_path / 'good') == hashlib.sha256(b'abc').hexdigest()
    storage._client = SimpleNamespace(get_object=lambda **_: {'ContentLength': 4, 'Body': io.BytesIO(b'abc')})
    with pytest.raises(IOError, match='Incomplete'):
        storage.download_snapshot_object('key', tmp_path / 'short')


def test_snapshot_distinguishes_live_corruption_aliases_and_absent_versions(tmp_path):
    registry = tmp_path / 'registry.db'
    with sqlite3.connect(registry) as db:
        db.execute('CREATE TABLE cloud_files(storage_key, checksum, size_bytes, deleted_at)')
        db.execute('CREATE TABLE cloud_file_versions(storage_key, checksum, size_bytes)')
        db.execute("INSERT INTO cloud_files VALUES('a','abc',3,'')")
        db.execute("INSERT INTO cloud_files VALUES('old','abc',3,'2026')")
        db.execute("INSERT INTO cloud_file_versions VALUES('lost','xyz',4)")
    db.close()
    obj = dict(storage_key='a', sha256='abc', size_bytes=3)
    assert cloud_drive._check_registry_objects(registry, [obj]) == dict(
        registry_keys_checked=1, history_missing_keys=1, history_alias_keys=1, history_complete=False,
        history_stats=dict(missing_objects=1, missing_rows=1, alias_objects=1, expired_rows=0)
    )
    with pytest.raises(SystemExit, match='mismatched'):
        cloud_drive._check_registry_objects(registry, [{**obj, 'sha256': 'wrong'}])


def test_history_counts_distinct_content_and_only_confirmed_expiry(tmp_path):
    registry = tmp_path / 'registry.db'
    with sqlite3.connect(registry) as db:
        db.execute('CREATE TABLE cloud_files(id,storage_key,checksum,size_bytes,deleted_at,current_version_id)')
        db.execute('CREATE TABLE cloud_file_versions(storage_key,checksum,size_bytes)')
        db.executemany('INSERT INTO cloud_files VALUES(?,?,?,?,?,?)', [
            ('a', '', 'expired', 3, 'today', ''), ('b', '', 'unknown', 5, 'today', ''),
            ('c', '', 'still-current', 3, 'today', 'v1')])
        db.executemany('INSERT INTO cloud_file_versions VALUES(?,?,?)', [
            ('one', 'abc', 3), ('two', 'abc', 3), ('two', 'def', 4)])
    db.close()
    result = cloud_drive._check_registry_objects(
        registry, [], expired={('a', 'today'), ('b', 'yesterday'), ('c', 'today')})
    assert result['history_stats'] == dict(missing_objects=4, missing_rows=5, alias_objects=0, expired_rows=1)
    assert result['history_missing_keys'] == 3
    assert not result['history_complete']


def test_cloud_drive_cli_s3_provider_backup_verify_and_restore_drill(tmp_path: Path, monkeypatch) -> None:
    state_dir = tmp_path / 'state'
    db_path = state_dir / 'cloud_drive.db'
    registry = CloudDriveRegistryDB(str(db_path))
    root = registry.ensure_root_folder(root_name='root')
    storage_key = 'objects/sha256/aa/bb/hello.txt'
    empty_key = 'objects/sha256/e3/b0/empty'
    payload = b'hello-provider'
    registry.upsert_file(
        folder_id=root.id,
        path='hello.txt',
        name='hello.txt',
        storage_key=storage_key,
        mime_type='text/plain',
        size_bytes=len(payload),
        checksum='',
    )
    config = {
        'qdrant_db_path': str(state_dir),
        'cloud_drive_db_path': str(db_path),
        'cloud_drive_storage': 's3',
        'cloud_drive_bucket': 'source',
        'cloud_drive_s3_endpoint': 'http://minio:9000',
    }

    class FakeS3Storage:
        buckets: dict[str, dict[str, bytes]] = {'source': {storage_key: payload, empty_key: b''}}

        def __init__(self, bucket: str) -> None:
            self.bucket = bucket
            self._client = self

        def list_keys(self) -> set[str]:
            return set(self.buckets.get(self.bucket, {}))

        def download_file(self, key: str, target: Path) -> None:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(self.buckets[self.bucket][key])

        def put_file(self, source: Path, key: str) -> None:
            self.buckets.setdefault(self.bucket, {})[key] = source.read_bytes()

        def delete(self, key: str) -> None:
            self.buckets[self.bucket].pop(key, None)

        def ensure_container(self) -> dict:
            created = self.bucket not in self.buckets
            self.buckets.setdefault(self.bucket, {})
            return {'ok': True, 'created': created}

        def delete_bucket(self, *, Bucket: str) -> None:
            assert not self.buckets.get(Bucket)
            self.buckets.pop(Bucket, None)

    monkeypatch.setattr(cloud_drive, 'load_config', lambda: dict(config))
    monkeypatch.setattr(cloud_drive, 'S3StorageAdapter', FakeS3Storage)
    monkeypatch.setattr(
        cloud_drive,
        'resolve_storage_adapter',
        lambda cfg: FakeS3Storage(str(cfg.get('cloud_drive_bucket') or '')),
    )
    snapshot = tmp_path / 'provider-snapshot'
    with sqlite3.connect(state_dir / 'work_shifts.db') as shifts:
        shifts.execute('CREATE TABLE shifts(id INTEGER PRIMARY KEY)')
    shifts.close()
    for suffix in ('.shared.sqlite3', '.diagnostics.sqlite3'):
        conn = sqlite3.connect(str(db_path) + suffix)
        conn.execute("CREATE TABLE state(id INTEGER PRIMARY KEY)")
        conn.close()
    config['cloud_drive_shared_folders'] = [{'path': 'Shared'}]

    assert cloud_drive.main(['provider-backup', '--output-dir', str(snapshot), '--workers', '2']) == 0
    assert (snapshot / 'state/work_shifts_db.db').is_file()
    assert (snapshot / 'state/shared_db.sqlite3').is_file()
    assert (snapshot / 'state/diagnostics_db.sqlite3').is_file()
    assert cloud_drive.main(['preflight', '--backup-dir', str(tmp_path)]) == 2
    assert cloud_drive.main(['provider-verify', str(snapshot)]) == 0
    assert (snapshot / 'provider-verify.json').is_file()
    monkeypatch.setattr(
        cloud_drive,
        '_verify_provider_snapshot',
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError('fresh verification artifact was ignored')),
    )
    assert cloud_drive.main(['provider-restore-drill', str(snapshot), '--sample-size', '1']) == 0

    manifest = json.loads((snapshot / 'manifest.json').read_text(encoding='utf-8'))
    assert manifest['object_count'] == 2
    assert {item['storage_key'] for item in manifest['objects']} == {storage_key, empty_key}
    assert (snapshot / 'objects' / storage_key).read_bytes() == payload
    artifact = json.loads((snapshot / 'restore-drill.json').read_text(encoding='utf-8'))
    assert artifact['round_trip_objects_checked'] == 1
    assert set(FakeS3Storage.buckets) == {'source'}
    freshness = cloud_drive_backup_freshness({**config, 'cloud_drive_backup_dir': str(tmp_path)})
    assert freshness['status'] == 'healthy'
    assert freshness['provider'] == 's3'
    assert cloud_drive.main(['preflight', '--backup-dir', str(tmp_path), '--min-free-gb', '0']) == 0
    artifact['history_complete'] = False
    (snapshot / 'restore-drill.json').write_text(json.dumps(artifact), encoding='utf-8')
    cfg = {**config, 'cloud_drive_backup_dir': str(tmp_path)}
    assert cloud_drive_backup_freshness(cfg)['status'] == 'history_incomplete'
    assert not cloud_drive_backup_freshness({**cfg, 'cloud_drive_bucket': 'other'})['ok']


def test_provider_cycle_reuses_only_verified_content_and_keeps_source(tmp_path, monkeypatch):
    registry = CloudDriveRegistryDB(str(tmp_path / 'registry.db'))
    registry.ensure_root_folder(root_name='root')
    cfg = dict(cloud_drive_db_path=str(tmp_path / 'registry.db'), cloud_drive_storage='s3',
               cloud_drive_bucket='source', cloud_drive_s3_endpoint='http://local.invalid',
               cloud_drive_backup_dir=str(tmp_path), qdrant_db_path=str(tmp_path))
    payload = b'unchanged'
    checksum = hashlib.sha256(payload).hexdigest()
    key = cloud_drive.CloudDriveService._immutable_storage_key(checksum=checksum, filename='test.txt')
    buckets = {'source': {key: payload, 'mutable': b'old'}}
    downloads = []

    class Storage:
        def __init__(self, cfg):
            self.bucket = cfg['cloud_drive_bucket']
            self._client = self

        def snapshot_sizes(self):
            return {k: len(v) for k, v in buckets[self.bucket].items()}

        def list_keys(self):
            return set(buckets[self.bucket])

        def download_file(self, k, target):
            if self.bucket == 'source':
                downloads.append(k)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(buckets[self.bucket][k])

        def ensure_container(self):
            assert self.bucket not in buckets
            buckets[self.bucket] = {}
            return {'created': True}

        def put_file(self, source, k):
            buckets[self.bucket][k] = source.read_bytes()

        def delete(self, k):
            assert self.bucket != 'source'
            del buckets[self.bucket][k]

        def delete_bucket(self, *, Bucket):
            assert not buckets[Bucket]
            del buckets[Bucket]

    monkeypatch.setattr(cloud_drive, 'load_config', lambda: cfg)
    monkeypatch.setattr(cloud_drive, 'S3StorageAdapter', Storage)
    monkeypatch.setattr(cloud_drive, 'resolve_storage_adapter', Storage)
    monkeypatch.setattr(cloud_drive.shutil, 'disk_usage', lambda path: SimpleNamespace(free=2 * 1024**3))
    with pytest.raises(SystemExit, match='недостаточно места'):
        cloud_drive.main(['provider-cycle'])
    assert not downloads
    initial = tmp_path / 's3-provider-0000'
    cloud_drive.main(['provider-backup', '--output-dir', str(initial)])
    assert not cloud_drive._verified_base(cfg, tmp_path)
    cloud_drive.main(['provider-verify', str(initial)])
    cloud_drive.main(['provider-restore-drill', str(initial)])
    assert not cloud_drive._verified_base({**cfg, 'cloud_drive_bucket': 'other'}, tmp_path)
    downloads.clear()
    buckets['source']['mutable'] = b'new'
    assert cloud_drive.main(['provider-cycle', '--reserve-gib', '1']) == 0
    latest = Path(cloud_drive_backup_freshness(cfg)['latest_path'])
    assert latest != initial
    assert downloads == ['mutable']
    assert (latest / 'objects' / key).samefile(initial / 'objects' / key)
    assert (initial / 'objects/mutable').read_bytes() == b'old'
    assert (latest / 'objects/mutable').read_bytes() == b'new'
    assert set(buckets) == {'source'}


def test_cloud_drive_cli_provider_reconcile_repairs_keys_and_soft_deletes_stale_rows(
    tmp_path: Path, monkeypatch
) -> None:
    state_dir = tmp_path / 'state'
    db_path = state_dir / 'cloud_drive.db'
    registry = CloudDriveRegistryDB(str(db_path))
    root = registry.ensure_root_folder(root_name='root')
    payload = b'recoverable-provider-object'
    checksum = hashlib.sha256(payload).hexdigest()
    canonical_key = f'objects/sha256/{checksum[:2]}/{checksum[2:4]}/{checksum}.txt'
    recoverable = registry.upsert_file(
        folder_id=root.id,
        path='recoverable.txt',
        name='recoverable.txt',
        storage_key='legacy/recoverable.txt',
        mime_type='text/plain',
        size_bytes=len(payload),
        checksum=checksum,
        source_path=str(tmp_path / 'removed-recoverable.txt'),
    )
    stale = registry.upsert_file(
        folder_id=root.id,
        path='stale.txt',
        name='stale.txt',
        storage_key='objects/sha256/ff/ff/missing.txt',
        mime_type='text/plain',
        size_bytes=7,
        checksum='f' * 64,
        source_path=str(tmp_path / 'removed-stale.txt'),
    )
    config = {
        'qdrant_db_path': str(state_dir),
        'cloud_drive_db_path': str(db_path),
        'cloud_drive_storage': 's3',
        'cloud_drive_bucket': 'source',
        'cloud_drive_s3_endpoint': 'http://minio:9000',
    }

    class FakeS3Storage:
        buckets: dict[str, dict[str, bytes]] = {'source': {canonical_key: payload}}

        def __init__(self, bucket: str) -> None:
            self.bucket = bucket

        def list_keys(self) -> set[str]:
            return set(self.buckets[self.bucket])

        def download_file(self, key: str, target: Path) -> None:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(self.buckets[self.bucket][key])

    monkeypatch.setattr(cloud_drive, 'load_config', lambda: dict(config))
    monkeypatch.setattr(cloud_drive, 'S3StorageAdapter', FakeS3Storage)
    monkeypatch.setattr(
        cloud_drive,
        'resolve_storage_adapter',
        lambda cfg: FakeS3Storage(str(cfg.get('cloud_drive_bucket') or 'source')),
    )
    snapshot = tmp_path / 'provider-snapshot'

    assert cloud_drive.main(['provider-backup', '--output-dir', str(snapshot)]) == 0
    assert cloud_drive.main(['provider-reconcile', str(snapshot)]) == 0
    assert registry.get_file_by_id(recoverable.id).storage_key == 'legacy/recoverable.txt'
    assert registry.get_file_by_id(stale.id).deleted_at == ''

    assert cloud_drive.main(['provider-reconcile', str(snapshot), '--apply']) == 0
    assert registry.get_file_by_id(recoverable.id).storage_key == canonical_key
    assert registry.get_file_by_id(stale.id).deleted_at
    assert cloud_drive.main(['provider-verify', str(snapshot)]) == 0
