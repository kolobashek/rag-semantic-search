from __future__ import annotations

import json
import os
import time
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace

import pytest
from filelock import Timeout

from rag_catalog.cli import disk_bridge as cli
from rag_catalog.core.cloud_drive.disk_bridge import PRIVATE, DiskBridge, signature
from rag_catalog.core.cloud_drive.registry import CloudDriveRegistryDB
from rag_catalog.core.cloud_drive.service import CloudDriveService
from rag_catalog.core.cloud_drive.storage import LocalStorageAdapter


@pytest.fixture
def setup(tmp_path):
    source = tmp_path / 'disk'
    folder = source / 'Shared'
    folder.mkdir(parents=True)
    file = folder / 'report.txt'
    file.write_bytes(b'initial')
    os.utime(file, (1700000000, 1700000000))
    service = CloudDriveService(registry=CloudDriveRegistryDB(str(tmp_path / 'cloud.db')),
                                storage=LocalStorageAdapter(str(tmp_path / 'storage')))
    service.bootstrap_from_catalog(str(source), import_files=True)
    shared = service.registry.get_folder_by_path('Shared')
    mapping = {'source': 'Shared', 'folder_id': shared.id}
    bridge = DiskBridge(service, source_root=str(source), mappings=[mapping],
                        state_path=str(tmp_path / 'bridge.db'), settle_seconds=0)
    return service, bridge, source, file


def contents(service, path='Shared/report.txt'):
    row = service.registry.get_file_by_path(path)
    return Path(service.storage.resolve_path(row.storage_key)).read_bytes()


@pytest.mark.skipif(os.name != 'nt', reason='Windows non-overwriting publication')
def test_scheduled_cli_exchanges_both_directions_under_instance_lock(setup, tmp_path, monkeypatch):
    service, bridge, source, file = setup
    (file.parent / 'from-disk.txt').write_bytes(b'disk')
    upload = tmp_path / 'upload.txt'
    upload.write_bytes(b'cloud')
    service.upload_file(parent_path='Shared', filename='from-cloud.txt', source_path=str(upload))
    spec = tmp_path / 'config.json'
    spec.write_text(json.dumps({'source_root': str(source), 'state_path': str(bridge.state_path),
                                'mappings': bridge.mappings, 'settle_seconds': 0}), encoding='utf-8')
    monkeypatch.setattr(cli, 'load_config', lambda: {})
    monkeypatch.setattr(cli.CloudDriveService, 'from_config', lambda cfg: service)
    monkeypatch.setattr(cli.psutil, 'virtual_memory', lambda: SimpleNamespace(available=4 * 1024**3))
    args = ['--config', str(spec), '--apply']
    assert cli.main(args) == 0
    status = Path(str(bridge.state_path) + '.status.json')
    report = json.loads(status.read_text(encoding='utf-8'))
    assert report['complete'] and not report['errors']
    assert report['counts']['imported'] == report['counts']['exported'] == 1
    assert contents(service, 'Shared/from-disk.txt') == b'disk'
    assert (file.parent / 'from-cloud.txt').read_bytes() == b'cloud'
    assert cli.main(args) == 0
    assert not json.loads(status.read_text(encoding='utf-8'))['changes']


def test_source_newer_preserves_history(setup):
    service, bridge, _, file = setup
    file.write_bytes(b'from disk')
    os.utime(file, (1700000200, 1700000200))
    report = bridge.run(apply=True)
    assert report['counts']['imported'] == 1
    assert contents(service) == b'from disk'
    assert len(service.registry.list_file_versions(path='Shared/report.txt')) == 2
    assert bridge.run(apply=True)['counts']['verified'] == 1


def test_bridge_indexed_subtree_matches_escaped_like_and_preserves_ascii_case_rules(setup):
    service, bridge, source, _ = setup
    for folder in ('А_1%', 'А_1%0', 'Аб1в', 'А_1% ещё'):
        child = source / folder / 'внутри'
        child.mkdir(parents=True)
        (child / 'file.txt').write_bytes(b'data')
    service.bootstrap_from_catalog(str(source), import_files=True)
    rows, folders = bridge.cloud_rows('А_1%')
    assert set(rows) == {'внутри/file.txt'}
    assert set(folders) == {'внутри'}
    assert rows['внутри/file.txt']['path'] == 'А_1%/внутри/file.txt'
    assert set(bridge.cloud_rows('sHARED')[0]) == {'report.txt'}
    with service.registry._connect() as db:
        for table in ('cloud_files', 'cloud_folders'):
            plan = db.execute(f'EXPLAIN QUERY PLAN SELECT * FROM {table} WHERE path >= ? AND path < ?',
                              ('А_1%/', 'А_1%0')).fetchall()
            assert 'SEARCH' in plan[0][3]


def test_unchanged_poll_does_not_rewrite_state_but_detects_one_edit(setup):
    service, bridge, _, file = setup
    (file.parent / 'child').mkdir()
    (file.parent / 'child' / 'same.txt').write_bytes(b'same')
    assert not bridge.run(apply=True)['errors']
    with bridge.connect() as db:
        db.executescript('''
            CREATE TABLE writes (kind TEXT, relative TEXT);
            CREATE TRIGGER touched BEFORE INSERT ON entries BEGIN
                INSERT INTO writes VALUES ('file', NEW.relative);
            END;
            CREATE TRIGGER seen BEFORE INSERT ON folders BEGIN
                INSERT INTO writes VALUES ('folder', NEW.relative);
            END;
        ''')
    idle = bridge.run(apply=True)
    assert not idle['errors'] and idle['scanned_files'] == 2
    with bridge.connect() as db:
        assert not db.execute('SELECT * FROM writes').fetchall()
    file.write_bytes(b'changed')
    os.utime(file, (1700000200, 1700000200))
    changed = bridge.run(apply=True)
    assert not changed['errors'] and changed['counts']['imported'] == 1
    assert contents(service) == b'changed'
    assert bridge.run(apply=True)['counts']['verified'] >= 1
    with bridge.connect() as db:
        assert [tuple(row) for row in db.execute('SELECT * FROM writes')] == [('file', 'report.txt')]


@pytest.mark.skipif(os.name != 'nt', reason='Windows non-overwriting publication')
def test_cloud_newer_is_exported_with_both_versions_retained(setup, tmp_path):
    service, bridge, _, file = setup
    incoming = tmp_path / 'upload.txt'
    incoming.write_bytes(b'from cloud')
    service.upload_file(parent_path='Shared', filename='report.txt', source_path=str(incoming))
    report = bridge.run(apply=True)
    assert report['counts']['exported'] == 1
    assert file.read_bytes() == b'from cloud'
    assert {Path(service.storage.resolve_path(v['storage_key'])).read_bytes()
            for v in service.registry.list_file_versions(path='Shared/report.txt')} == {b'initial', b'from cloud'}
    assert not report['errors']
    assert bridge.run(apply=True)['counts']['verified'] == 1


def test_equal_timestamp_conflict_never_overwrites(setup):
    service, bridge, _, file = setup
    file.write_bytes(b'different size and same time')
    os.utime(file, (1700000000, 1700000000))
    report = bridge.run(apply=True)
    assert report['counts']['conflict'] == 1
    assert report['complete'] is False
    assert contents(service) == b'initial'
    assert file.read_bytes() == b'different size and same time'
    assert bridge.run(apply=True)['counts']['conflict'] == 1
    assert len(service.registry.list_file_versions(path='Shared/report.txt')) == 2


def test_new_source_file_is_imported(setup):
    service, bridge, _, file = setup
    added = file.parent / 'new.txt'
    added.write_bytes(b'new')
    report = bridge.run(apply=True)
    assert report['counts']['imported'] == 1
    assert contents(service, 'Shared/new.txt') == b'new'


@pytest.mark.skipif(os.name != 'nt', reason='Windows non-overwriting publication')
def test_new_cloud_file_is_exported(setup, tmp_path):
    service, bridge, _, file = setup
    upload = tmp_path / 'upload'
    upload.write_bytes(b'new cloud')
    service.upload_file(parent_path='Shared', filename='new.txt', source_path=str(upload))
    report = bridge.run(apply=True)
    assert report['counts']['exported'] == 1
    assert (file.parent / 'new.txt').read_bytes() == b'new cloud'


def test_cloud_deletion_never_resurrects_or_deletes_local_file(setup):
    service, bridge, _, file = setup
    service.registry.delete_file('Shared/report.txt')
    assert bridge.run(apply=True)['counts']['cloud_deleted'] == 1
    assert file.read_bytes() == b'initial'
    assert service.registry.get_file_by_path('Shared/report.txt').deleted_at


def test_source_deletion_never_deletes_cloud_or_recreates_local_file(setup):
    service, bridge, _, file = setup
    bridge.run(apply=True)
    file.unlink()
    assert bridge.run(apply=True)['counts']['source_deleted'] == 1
    assert bridge.run(apply=True)['counts']['source_deleted'] == 1
    assert contents(service) == b'initial'
    assert not file.exists()


def test_first_pass_missing_imported_source_requires_review(setup):
    service, bridge, _, file = setup
    file.unlink()
    assert bridge.run(apply=True)['counts']['source_missing_review'] == 1
    assert not file.exists()


def test_unmounted_source_is_not_an_empty_disk(setup):
    service, bridge, source, file = setup
    source.rename(source.with_name('disconnected'))
    with pytest.raises(FileNotFoundError):
        bridge.run(apply=True)
    assert contents(service) == b'initial'


def test_home_mapping_is_rejected_and_not_exported(setup):
    service, bridge, source, _ = setup
    home = service.registry.ensure_user_home_folder(username='private')
    (source / 'private').mkdir()
    bridge.mappings = [{'source': 'private', 'folder_id': home.id}]
    report = bridge.run(apply=True)
    assert 'Personal' in report['errors'][0]['error']
    assert not list((source / 'private').iterdir())


def test_new_user_home_matching_source_alias_is_excluded(setup):
    service, bridge, _, _ = setup
    service.registry.ensure_user_home_folder(username='Shared')
    assert 'Personal' in bridge.run(apply=True)['errors'][0]['error']


def test_scope_is_explicit_and_limit_is_bounded(setup):
    service, bridge, source, file = setup
    private = source / 'private'
    private.mkdir()
    (private / 'secret.txt').write_bytes(b'private')
    for n in range(4):
        (file.parent / f'new{n}.txt').write_bytes(b'new')
    report = bridge.run(apply=True, max_files=2)
    assert report['counts']['imported'] == 2
    assert report['counts']['pending'] == 2
    assert service.registry.get_file_by_path('private/secret.txt') is None


def test_settle_observations_and_preview_do_not_write(setup):
    service, bridge, _, file = setup
    bridge.settle_seconds = 60
    file.write_bytes(b'new')
    report = bridge.run(apply=True)
    assert report['counts']['settling'] == 1
    with bridge.connect() as db:
        db.execute('UPDATE entries SET since=?', (time.time() - 120,))
    report = bridge.run()
    assert report['counts']['planned'] == 1
    assert contents(service) == b'initial'


def test_changed_mapping_cannot_reuse_state(setup):
    _, bridge, _, _ = setup
    with pytest.raises(ValueError, match='Mappings changed'):
        DiskBridge(bridge.service, source_root=str(bridge.root),
                   mappings=[{**bridge.mappings[0], 'source': 'Other'}],
                   state_path=str(bridge.state_path))


@pytest.mark.skipif(os.name != 'nt', reason='Windows sharing violation')
def test_locked_destination_is_preserved_and_can_retry_after_unlock(setup, tmp_path):
    service, bridge, source, file = setup
    upload = tmp_path / 'new'
    upload.write_bytes(b'new cloud')
    service.upload_file(parent_path='Shared', filename='report.txt', source_path=str(upload))
    with file.open('r+b'):
        report = bridge.run(apply=True)
    assert report['errors']
    assert file.read_bytes() == b'initial'
    assert contents(service) == b'new cloud'
    assert bridge.run(apply=True)['counts']['exported'] == 1
    assert (source / PRIVATE).is_dir()


def test_pending_operation_is_never_retried_blindly(setup):
    _, bridge, _, _ = setup
    with bridge.connect() as db:
        db.execute('INSERT INTO operations VALUES (?,?,?,?,?,?)',
                   ('op', bridge.mappings[0]['folder_id'], 'report.txt', '/staged', 'pending', time.time()))
    assert bridge.run(apply=True)['counts']['recovery_required'] == 1


def test_file_changed_after_comparison_is_deferred(setup):
    service, bridge, _, file = setup
    row = service.registry.get_file_by_path('Shared/report.txt')
    sig = signature(file)
    file.write_bytes(b'concurrent')
    assert bridge.exchange(bridge.mappings[0], 'Shared', 'report.txt', sig, asdict(row), set()) == 'source_busy'
    assert contents(service) == b'initial'


@pytest.mark.parametrize('deleted_name,live_name', [('OLD', 'old'), ('old', 'OLD')])
def test_trashed_alias_is_not_a_second_live_folder(setup, deleted_name, live_name):
    service, bridge, _, _ = setup
    registry = service.registry
    registry.create_folder(parent_path='Shared', name=deleted_name)
    registry.delete_folder(f'Shared/{deleted_name}')
    registry.create_folder(parent_path='Shared', name=live_name)
    _, folders = bridge.cloud_rows('Shared', [live_name])
    assert folders['old']['path'] == f'Shared/{live_name}'
    assert not bridge.run(apply=False)['errors']
    with pytest.raises(RuntimeError, match='trashed cloud alias'):
        bridge.cloud_rows('Shared', [deleted_name])


def test_two_live_folder_aliases_still_require_review(setup):
    service, bridge, _, _ = setup
    for name in ('OLD', 'old'):
        service.registry.create_folder(parent_path='Shared', name=name)
    with pytest.raises(RuntimeError, match='Case-colliding'):
        bridge.cloud_rows('Shared')


def test_deleted_parent_is_not_recreated(setup):
    service, bridge, _, file = setup
    service.registry.create_folder(parent_path='Shared', name='Old')
    service.registry.delete_folder('Shared/Old')
    folder = file.parent / 'Old'
    folder.mkdir()
    (folder / 'new.txt').write_bytes(b'new')
    report = bridge.run(apply=True)
    assert report['counts']['cloud_deleted'] == 1
    assert service.registry.get_folder_by_path('Shared/Old') is None


def test_internal_staging_is_not_imported(setup):
    service, bridge, _, file = setup
    (file.parent / '.rag-private').mkdir()
    (file.parent / '.rag-private' / 'old.txt').write_bytes(b'old')
    (file.parent / '~$office.docx').write_bytes(b'lock')
    bridge.run(apply=True)
    assert service.registry.get_file_by_path('Shared/.rag-private/old.txt') is None
    assert service.registry.get_file_by_path('Shared/~$office.docx') is None


def test_empty_source_folder_is_imported(setup):
    service, bridge, _, file = setup
    (file.parent / 'empty').mkdir()
    assert bridge.run(apply=True)['counts']['folders_created'] == 1
    assert service.registry.get_folder_by_path('Shared/empty')


def test_new_empty_cloud_folder_is_exported(setup):
    service, bridge, _, file = setup
    service.registry.create_folder(parent_path='Shared', name='new-empty')
    assert bridge.run(apply=True)['counts']['folders_created'] == 1
    assert (file.parent / 'new-empty').is_dir()


def test_preparing_cleanup_never_removes_an_old_copy(setup):
    _, bridge, source, _ = setup
    from rag_catalog.core.cloud_drive.disk_bridge import OWNER
    private = source / PRIVATE
    stage = private / ('f' * 32)
    stage.mkdir(parents=True)
    (private / 'owner.txt').write_text(OWNER, encoding='ascii')
    (stage / 'old').write_bytes(b'original')
    with bridge.connect() as db:
        db.execute('INSERT INTO operations VALUES (?,?,?,?,?,?)',
                   ('f' * 32, bridge.mappings[0]['folder_id'], 'report.txt', str(stage), 'preparing', time.time()))
    with pytest.raises(RuntimeError, match='Unexpected'):
        bridge.run(apply=True)
    assert (stage / 'old').read_bytes() == b'original'


def test_nested_personal_folder_fences_mapping(setup):
    service, bridge, _, _ = setup
    with service.registry._connect() as db:
        db.execute("INSERT INTO cloud_user_folders VALUES ('private','private-id','Shared/private','now','now')")
    assert 'Personal' in bridge.run(apply=True)['errors'][0]['error']


def test_metadata_preview_does_not_create_folders(setup):
    service, bridge, _, file = setup
    (file.parent / 'empty').mkdir()
    report = bridge.run()
    assert report['counts']['folder_pending'] == 1
    assert service.registry.get_folder_by_path('Shared/empty') is None


def test_second_bridge_instance_cannot_transfer(setup):
    service, bridge, _, _ = setup
    second = DiskBridge(service, source_root=str(bridge.root), mappings=bridge.mappings,
                        state_path=str(bridge.state_path), settle_seconds=0)
    with bridge.lock, pytest.raises(Timeout):
        second.run(apply=True)


@pytest.mark.skipif(os.name != 'nt', reason='Windows non-overwriting publication')
def test_cloud_changes_while_staging_never_overwrite_source(setup, tmp_path, monkeypatch):
    service, bridge, _, file = setup
    upload = tmp_path / 'new'
    upload.write_bytes(b'new cloud')
    service.upload_file(parent_path='Shared', filename='report.txt', source_path=str(upload))
    original = bridge.assert_current

    def changed(*args):
        upload.write_bytes(b'concurrent cloud')
        service.upload_file(parent_path='Shared', filename='report.txt', source_path=str(upload))
        return original(*args)

    monkeypatch.setattr(bridge, 'assert_current', changed)
    report = bridge.run(apply=True)
    assert 'Cloud version changed' in report['errors'][0]['error']
    assert file.read_bytes() == b'initial'
    monkeypatch.setattr(bridge, 'assert_current', original)
    assert bridge.run(apply=True)['counts']['exported'] == 1
    assert file.read_bytes() == b'concurrent cloud'


def test_failed_source_inventory_does_not_export_partial_view(setup, monkeypatch):
    service, bridge, _, file = setup

    def offline(*args, **kwargs):
        raise OSError('source disconnected midway')

    monkeypatch.setattr(bridge, 'inventory', offline)
    report = bridge.run(apply=True)
    assert report['errors']
    assert not report['changes']
    assert file.read_bytes() == contents(service) == b'initial'


def test_new_child_cannot_recreate_previously_missing_parent(setup, tmp_path):
    service, bridge, _, file = setup
    service.registry.create_folder(parent_path='Shared', name='old-missing')
    with service.registry._connect() as db:
        db.execute("UPDATE cloud_folders SET created_at='2020-01-01T00:00:00+00:00' "
                   "WHERE path='Shared/old-missing'")
    service.registry.create_folder(parent_path='Shared/old-missing', name='new-child')
    upload = tmp_path / 'upload'
    upload.write_bytes(b'new')
    service.upload_file(parent_path='Shared/old-missing/new-child', filename='new.txt', source_path=str(upload))
    report = bridge.run(apply=True)
    assert report['counts']['source_missing_review'] == 1
    assert report['counts']['folder_missing_review'] == 2
    assert not (file.parent / 'old-missing').exists()


@pytest.mark.skipif(os.name != 'nt', reason='Windows non-overwriting publication')
def test_cloud_write_after_import_is_not_marked_as_synced(setup, tmp_path, monkeypatch):
    service, bridge, _, file = setup
    file.write_bytes(b'new disk')
    os.utime(file, (1700000200, 1700000200))
    original = service.reconcile_file_from_source
    upload = tmp_path / 'concurrent'
    upload.write_bytes(b'newer cloud')

    def concurrent(**kwargs):
        result = original(**kwargs)
        service.upload_file(parent_path='Shared', filename='report.txt', source_path=str(upload))
        return result

    monkeypatch.setattr(service, 'reconcile_file_from_source', concurrent)
    assert bridge.run(apply=True)['counts']['imported'] == 1
    monkeypatch.setattr(service, 'reconcile_file_from_source', original)
    assert bridge.run(apply=True)['counts']['exported'] == 1
    assert file.read_bytes() == b'newer cloud'



@pytest.mark.skipif(os.name != 'nt', reason='Windows non-overwriting publication')
def test_delete_immediately_after_export_is_not_undone(setup, tmp_path):
    service, bridge, _, file = setup
    upload = tmp_path / 'new'
    upload.write_bytes(b'new cloud')
    service.upload_file(parent_path='Shared', filename='new.txt', source_path=str(upload))
    assert bridge.run(apply=True)['counts']['exported'] == 1
    (file.parent / 'new.txt').unlink()
    assert bridge.run(apply=True)['counts']['source_deleted'] == 1
    service.upload_file(parent_path='Shared', filename='new.txt', source_path=str(upload))
    bridge.run(apply=True)
    assert not (file.parent / 'new.txt').exists()


def test_content_match_does_not_replace_deletion_history(setup):
    service, bridge, _, file = setup
    bridge.run(apply=True)
    moved = file.rename(file.with_name('renamed.txt'))
    result = bridge.run(apply=True)
    assert result['counts']['source_deleted_elsewhere'] == 1
    assert result['counts']['imported'] == 1
    assert result['content_check']['files'] == 1
    with bridge.connect() as db:
        assert db.execute("SELECT outcome FROM entries WHERE relative='report.txt'").fetchone()[0] == 'source_deleted'
    assert bridge.run(apply=True)['content_check']['cached'] == 1
    moved.unlink()
    again = bridge.run(apply=True)
    assert again['counts']['source_deleted'] == 2
    assert 'source_deleted_elsewhere' not in again['counts']
    assert not file.exists() and not moved.exists()
    assert contents(service) == b'initial'


def test_initial_absence_recognized_across_bindings_and_rechecked(setup, monkeypatch):
    service, _, source, file = setup
    other = source / 'Other'
    other.mkdir()
    service.registry.ensure_import_folder(path='Other', source_path=str(other))
    new = file.rename(other / 'new.txt')
    mappings = [{'source': name, 'folder_id': service.registry.get_folder_by_path(name).id}
                for name in ['Other', 'Shared']]
    bridge = DiskBridge(service, source_root=str(source), mappings=mappings,
                        state_path=str(source.parent / 'cross.db'), settle_seconds=0)
    result = bridge.run(apply=True)
    assert result['counts']['source_elsewhere'] == 1
    assert not result['counts']['source_missing_review']
    assert result['complete'] and not file.exists()
    # The registry alone is insufficient even when both size and mtime agree.
    before = new.stat()
    new.write_bytes(b'changed')
    os.utime(new, ns=(before.st_atime_ns, before.st_mtime_ns))
    monkeypatch.setattr('rag_catalog.core.cloud_drive.disk_matches.CACHE_SECONDS', 0)
    result = bridge.run(apply=True)
    assert result['counts']['source_missing_review'] == 1
    assert not result['complete']
    assert 'source_elsewhere' not in result['counts']
    assert new.read_bytes() == b'changed' and not file.exists()


def test_content_evidence_bounded_unstable_and_unreadable(setup, monkeypatch):
    from rag_catalog.core.cloud_drive import disk_matches

    _, bridge, _, file = setup
    moved = file.rename(file.with_name('renamed.txt'))
    monkeypatch.setattr(disk_matches, 'MAX_READ_BYTES', 2)
    result = bridge.run(apply=True)
    assert result['counts']['source_missing_review'] == 1
    assert result['content_check']['deferred'] == 1
    monkeypatch.setattr(disk_matches, 'MAX_READ_BYTES', 100)
    real = disk_matches.compute_file_checksum

    def unreadable(path):
        raise PermissionError('private')

    monkeypatch.setattr(disk_matches, 'compute_file_checksum', unreadable)
    result = bridge.run(apply=True)
    assert result['counts']['source_missing_review'] == 1
    assert result['content_check']['unreadable'] == 1
    assert not result['complete'] and 'private' not in str(result)

    def unstable(path):
        value = real(path)
        os.utime(path, (1700000100, 1700000100))
        return value

    monkeypatch.setattr(disk_matches, 'compute_file_checksum', unstable)
    result = bridge.run(apply=True)
    assert result['counts']['source_missing_review'] == 1
    assert result['content_check']['unreadable'] == 1
    assert moved.read_bytes() == b'initial' and not file.exists()


def test_detect_only_active_nonempty_files_in_approved_roots(setup):
    service, bridge, source, file = setup
    empty = file.with_name('empty.txt')
    empty.touch()
    service.import_missing_file_from_source(path='Shared/empty.txt', source_path=str(empty), apply=True)
    empty.rename(file.with_name('empty2.txt'))
    hidden = source / 'NotMapped'
    hidden.mkdir()
    file.rename(hidden / file.name)
    result = bridge.run(apply=True)
    assert result['counts']['source_missing_review'] == 2
    assert 'source_elsewhere' not in result['counts']
    assert not file.exists() and not empty.exists()


@pytest.mark.parametrize('previous', ['matched_metadata', 'verified'])
def test_matching_size_fallback_finds_bytes_despite_stale_registry_digest(setup, previous):
    service, bridge, _, file = setup
    second = file.with_name('other.xls')
    second.write_bytes(b'changed')
    os.utime(second, (1700000000, 1700000000))
    service.import_missing_file_from_source(path='Shared/other.xls', source_path=str(second), apply=True)
    bridge.run(apply=False)
    with bridge.connect() as db:
        db.execute("UPDATE entries SET outcome=? WHERE relative='other.xls'", (previous,))
    second.write_bytes(file.read_bytes())
    os.utime(second, (1700000000, 1700000000))
    file.rename(file.parent.parent / 'outside')
    result = bridge.run(apply=False)
    assert result['counts'][previous] == 1
    assert result['counts']['source_deleted_elsewhere'] == 1
    assert result['content_check']['different_hint'] == 1
    assert result['changes'] == [] and not file.exists()
    assert contents(service, 'Shared/other.xls') == b'changed'
    assert second.read_bytes() == b'initial'
    with bridge.connect() as db:
        assert db.execute("SELECT outcome FROM entries WHERE relative='report.txt'").fetchone()[0] == 'source_deleted'


def test_full_tree_match_respects_empty_subfolders_and_never_restores(setup):
    service, bridge, _, file = setup
    old = file.parent / 'old'
    (old / 'inner').mkdir(parents=True)
    (old / 'empty').mkdir()
    (old / 'inner' / 'a').write_bytes(b'first')
    (old / 'b').write_bytes(b'second')
    bridge.run(apply=True)
    moved = old.rename(file.parent / 'new')
    report = bridge.run(apply=True)
    assert not report['errors']
    assert report['counts']['folder_elsewhere'] == 2  # old + inner, never empty
    assert report['counts']['folder_missing_review'] == 1
    assert report['counts']['source_deleted_elsewhere'] == 2
    assert not old.exists()
    assert contents(service, 'Shared/old/inner/a') == b'first'
    with bridge.connect() as db:
        assert db.execute("SELECT count(*) FROM folders WHERE relative LIKE 'old%'").fetchone()[0] == 3
    (moved / 'empty').rename(moved / 'different')
    check = bridge.run(apply=False)
    assert check['counts']['folder_elsewhere'] == 1
    assert check['counts']['folder_missing_review'] == 3  # old, old/empty, new/empty
    assert not old.exists() and not check['changes']


@pytest.mark.parametrize('reverse', [True, False])
def test_stale_candidate_with_regular_duplicate_not_counted_as_rescue(setup, reverse):
    from collections import Counter

    from rag_catalog.core.cloud_drive.disk_bridge import safe_child
    from rag_catalog.core.cloud_drive.disk_matches import DiskMatches
    from rag_catalog.core.cloud_drive.storage import compute_file_checksum

    _, bridge, _, file = setup
    copies = [file, file.with_name('other'), file.with_name('third')]
    copies[1].write_bytes(b'changed')
    copies[2].write_bytes(file.read_bytes())
    first, second = [dict(size_bytes=7, checksum=compute_file_checksum(p)) for p in copies[:2]]
    matches = DiskMatches()
    matches.observe('root', 'absent-a', '', first, 'source_deleted')
    matches.observe('root', 'absent-b', '', second, 'source_deleted')
    candidates = list(zip(copies, [second, second, first]))
    for path, hint in reversed(candidates) if reverse else candidates:
        matches.observe('root', path.name, signature(path), hint, 'verified')
    report = {'counts': Counter(source_deleted=2), 'errors': []}
    matches.classify(bridge, report, {'root': file.parent}, safe_child)
    assert report['counts']['source_deleted_elsewhere'] == 2
    assert not report['content_check'].get('different_hint')


@pytest.mark.parametrize('difference', ['extra', 'extra_folder', 'renamed', 'different_bytes', 'split', 'zero'])
def test_similar_trees_do_not_count_as_exact(setup, difference):
    _, bridge, _, file = setup
    old = file.parent / 'old'
    old.mkdir()
    (old / 'a').write_bytes(b'aaa')
    (old / 'b').write_bytes(b'' if difference == 'zero' else b'bbb')
    bridge.run(apply=True)
    new = old.rename(file.parent / 'new')
    if difference == 'extra':
        (new / 'c').write_bytes(b'aaa')
    elif difference == 'extra_folder':
        (new / 'sub').mkdir()
    elif difference == 'renamed':
        (new / 'a').rename(new / 'c')
    elif difference == 'different_bytes':
        (new / 'a').write_bytes(b'bbb')
    elif difference == 'split':
        (new / 'b').rename(file.parent / 'b')
    result = bridge.run(apply=True)
    assert not result['errors']
    assert not result['counts']['folder_elsewhere']
    assert not result['counts']['folder_multiple_elsewhere']
    assert result['counts']['folder_missing_review'] == 1
    assert not result['complete'] and not old.exists()


def test_folder_candidates_require_individual_checks_across_mappings(setup, monkeypatch):
    service, _, source, file = setup
    other = source / 'Other'
    other.mkdir()
    service.registry.ensure_import_folder(path='Other', source_path=str(other))
    mappings = [{'source': name, 'folder_id': service.registry.get_folder_by_path(name).id}
                for name in ['Other', 'Shared']]
    bridge = DiskBridge(service, source_root=str(source), mappings=mappings,
                        state_path=str(source.parent / 'trees.db'), settle_seconds=0)
    old = file.parent / 'original'
    old.mkdir()
    for folder in (old, other):
        (folder / 'same.txt').write_bytes(b'content')
    bridge.run(apply=True)
    new = old.rename(file.parent / 'another')
    monkeypatch.setattr('rag_catalog.core.cloud_drive.disk_matches.MAX_READ_FILES', 1)
    first = bridge.run(apply=True)
    assert first['counts']['source_deleted_elsewhere'] == 1
    assert first['content_check']['deferred'] == 1
    assert first['counts']['folder_missing_review'] == 1
    assert not first['counts']['folder_elsewhere']
    again = bridge.run(apply=False)
    assert again['counts']['folder_multiple_elsewhere'] == 1
    assert not again['counts']['folder_missing_review']
    assert not again['complete']
    (new / 'extra').mkdir()
    final = bridge.run(apply=False)
    assert final['counts']['folder_elsewhere'] == 1
    assert not final['counts']['folder_multiple_elsewhere']
    assert final['counts']['folder_pending'] == 1 and not final['complete']
    assert bridge.run(apply=True)['complete'] and not old.exists()
