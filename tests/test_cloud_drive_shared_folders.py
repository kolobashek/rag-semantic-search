from __future__ import annotations

import os
import shutil
import stat
import threading
import time
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from rag_catalog.core.cloud_drive.registry import CloudDriveRegistryDB
from rag_catalog.core.cloud_drive.service import CloudDriveService
from rag_catalog.core.cloud_drive.storage import LocalStorageAdapter


def test_share_schema_once_per_file_without_caching_mounts_or_connections(tmp_path, monkeypatch):
    from rag_catalog.core.cloud_drive.shared_folders import SharedFolders

    registry = SimpleNamespace(db_path=str(tmp_path / "drive.db"))
    calls = []
    initialize = SharedFolders._initialize_schema

    def counted(path):
        calls.append(path)
        initialize(path)

    monkeypatch.setattr(SharedFolders, "_initialize_schema", staticmethod(counted))

    def mount(name):
        return SharedFolders(registry, [{"path": name, "source_path": str(tmp_path / name)}])

    with ThreadPoolExecutor(max_workers=4) as pool:
        shares = list(pool.map(mount, ["Scans", "Other", "New", "Files"]))
    assert len(calls) == 1
    assert [s.shares[0].path for s in shares] == ["Scans", "Other", "New", "Files"]
    Path(shares[0].db_path).rename(tmp_path / "old.db")
    with mount("Replaced").connect() as db:
        assert db.execute("SELECT COUNT(*) FROM operations").fetchone()[0] == 0
    assert len(calls) == 2


@pytest.fixture
def shared(tmp_path):
    root = tmp_path / 'smb'
    root.mkdir()
    service = CloudDriveService(
        registry=CloudDriveRegistryDB(str(tmp_path / 'registry.db')),
        storage=LocalStorageAdapter(str(tmp_path / 'objects')),
        shared_folders=[{'path': 'Scans', 'source_path': str(root), 'settle_seconds': 1}],
    )
    service.registry.ensure_root_folder(root_name='Cloud Drive')
    service._ensure_folder_path('Scans')
    return service, root


def settle(service, root):
    for parent, _, files in os.walk(root):
        for name in files:
            os.utime(os.path.join(parent, name), (time.time() - 120, time.time() - 120))
    bridge = service.shared_folders
    bridge.scan(service, bridge.shares[0])
    with bridge.connect() as conn:
        conn.execute('UPDATE observations SET since=?', (time.time() - 120,))
    return bridge.scan(service, bridge.shares[0])


def test_fast_scan_closed_file_and_recovery_fence(shared, monkeypatch):
    from rag_catalog.core.cloud_drive import scan_arrivals as fast
    service, root = shared
    bridge = service.shared_folders
    share = bridge.shares[0]
    pulses = fast.Arrivals()
    monkeypatch.setattr(fast, 'arrivals', pulses)
    if os.name != 'nt':
        monkeypatch.setattr(fast, 'read_finished', lambda p: p.open('rb'))
    file = root / 'scan.pdf'
    file.write_bytes(b'%PDF-1.4\nunfinished')
    logical = fast.scan_path(share, file)
    fast.import_arrival(service, share, logical)
    assert not service.registry.get_node_by_path(logical)
    file.write_bytes(b'%PDF-1.4\n%%EOF\n')
    if os.name == 'nt':
        with file.open('ab') as writer, pytest.raises(PermissionError):
            fast.import_arrival(service, share, logical)
    assert pulses.read(0)[1] == []
    fast.import_arrival(service, share, logical)
    node = service.registry.get_node_by_path(logical)
    assert node and service.storage.exists(node.storage_key)
    before, paths = pulses.read(0)
    assert paths == [logical] and pulses.read(before)[1] == []
    fast.import_arrival(service, share, logical)
    assert len(service.registry.list_file_versions(path=logical)) == 1
    with bridge.connect() as db:
        db.execute("INSERT INTO operations VALUES ('blocked', ?, 'upload_file', ?, '', 'pending', 0, 0)",
                   (share.path, logical))
    with pytest.raises(RuntimeError, match='recovery required'):
        fast.import_arrival(service, share, logical)
    assert fast.scan_path(share, root / '.RAG-CLOUD' / 'a.pdf') is None
    assert fast.scan_path(share, root.parent / 'other.pdf') is None
    assert fast.scan_path(share, root / 'foo.tmp') is None


@pytest.mark.parametrize('obstacle', ['busy_share', 'unfinished_pdf'])
def test_scanner_retries_without_another_filesystem_event(shared, monkeypatch, obstacle):
    from filelock import FileLock
    from rag_catalog.core.cloud_drive import scan_arrivals as fast

    service, root = shared
    bridge = service.shared_folders
    share = bridge.shares[0]
    monkeypatch.setattr(fast, 'arrivals', fast.Arrivals())
    if os.name != 'nt':
        monkeypatch.setattr(fast, 'read_finished', lambda p: p.open('rb'))
    file = root / 'scan.pdf'
    logical = fast.scan_path(share, file)
    queued = time.monotonic() - (100 if obstacle == 'busy_share' else 1)
    pending = {logical: (0, queued)}
    guard = threading.Lock()
    complete = b'%PDF-1.4\n%%EOF\n'
    if obstacle == 'busy_share':
        file.write_bytes(complete)
        with FileLock(bridge.lock.lock_file, timeout=0):
            fast._process_pending(service, share, pending, guard)
    else:
        file.write_bytes(b'%PDF-1.4\n')
        fast._process_pending(service, share, pending, guard)
        file.write_bytes(complete)
    assert pending[logical][1] == queued
    assert not service.registry.get_file_by_path(logical)
    assert fast.arrivals.read(0)[1] == []
    pending[logical] = (0, queued)
    fast._process_pending(service, share, pending, guard)
    assert not pending
    node = service.registry.get_file_by_path(logical)
    assert node and service.storage.exists(node.storage_key)
    assert fast.arrivals.read(0)[1] == [logical]


def test_inventory_wakes_only_for_newly_published_scans(shared, monkeypatch):
    from rag_catalog.core.cloud_drive import scan_arrivals as fast

    service, root = shared
    bridge = service.shared_folders
    share = bridge.shares[0]
    monkeypatch.setattr(fast, 'MOUNT', share.path)
    monkeypatch.setattr(fast, 'arrivals', fast.Arrivals())
    for name in ['scan.pdf', 'other.txt']:
        p = root / name
        p.write_bytes(b'%PDF-1.4\n%%EOF\n')
        os.utime(p, (time.time() - 120, time.time() - 120))
    def on_import(mount, physical):
        logical = f'{mount.path}/{physical.name}'
        node = service.registry.get_file_by_path(logical)
        assert node and service.storage.exists(node.storage_key)
        fast.notify_inventory_import(mount, physical)

    bridge.scan(service, share, on_file_imported=on_import)
    assert fast.arrivals.read(0)[1] == []
    with bridge.connect() as conn:
        conn.execute('UPDATE observations SET since=?', (time.time() - 120,))
    bridge.tick(service, on_file_imported=on_import)
    cursor, paths = fast.arrivals.read(0)
    assert paths == ['Scans/scan.pdf']
    bridge.scan(service, share, on_file_imported=on_import)
    monkeypatch.setattr(fast, 'MOUNT', 'Another')
    fast.notify_inventory_import(share, root / 'scan.pdf')
    assert fast.arrivals.read(cursor)[1] == []


def test_external_create_edit_delete_restore(shared):
    service, root = shared
    file = root / 'scan.txt'
    file.write_text('original')
    assert settle(service, root)['imported'] == 1
    original = service.registry.get_file_by_path('Scans/scan.txt')
    assert service.storage.exists(original.storage_key)
    file.write_text('edited on SMB')
    settle(service, root)
    assert service.registry.get_file_by_path(original.path).checksum != original.checksum
    file.unlink()
    service.shared_folders.scan(service, service.shared_folders.shares[0])
    assert service.list_trash()['count'] == 1
    service.restore_node(original.path)
    assert file.read_text() == 'edited on SMB'
    assert service.list_trash()['count'] == 0


def test_cloud_upload_move_delete_restore(shared, tmp_path):
    service, root = shared
    source = tmp_path / 'payload.txt'
    source.write_text('cloud content')
    service.create_folder(parent_path='Scans', name='team')
    result = service.upload_file(parent_path='Scans/team', filename='scan.txt', source_path=str(source))
    assert (root / 'team' / 'scan.txt').read_text() == 'cloud content'
    settle(service, root)
    service.move_node(source_path=result['path'], dest_parent_path='Scans/team', new_name='renamed.txt')
    assert not (root / 'team' / 'scan.txt').exists()
    service.delete_node('Scans/team')
    assert not (root / 'team').exists()
    assert list((root / '.rag-cloud').glob('*/old/renamed.txt'))
    service.restore_node('Scans/team')
    assert (root / 'team' / 'renamed.txt').read_text() == 'cloud content'


def test_unavailable_share_does_not_delete_registry(shared):
    service, root = shared
    (root / 'scan.txt').write_text('retained')
    settle(service, root)
    root.rename(root.with_name('offline'))
    with pytest.raises(OSError):
        service.shared_folders.scan(service, service.shared_folders.shares[0])
    assert not service.registry.get_file_by_path('Scans/scan.txt').deleted_at


def test_pending_printer_write_is_not_imported(shared):
    service, root = shared
    (root / 'scan.txt').write_text('partial')
    service.shared_folders.scan(service, service.shared_folders.shares[0])
    assert service.registry.get_file_by_path('Scans/scan.txt') is None


def test_unseen_smb_content_not_overwritten_or_deleted(shared, tmp_path):
    service, root = shared
    file = root / 'scan.txt'
    file.write_text('original')
    settle(service, root)
    file.write_text('external changes')
    source = tmp_path / 'new.txt'
    source.write_text('cloud changes')
    with pytest.raises(RuntimeError):
        service.upload_file(parent_path='Scans', filename='scan.txt', source_path=str(source))
    with pytest.raises(RuntimeError):
        service.delete_node('Scans/scan.txt')
    assert file.read_text() == 'external changes'


@pytest.mark.parametrize('path', ['Scans', 'Scans/../outside', 'Scans/.rag-cloud/item', './Scans/item'])
def test_protected_paths(shared, path):
    service, _ = shared
    with pytest.raises(RuntimeError):
        service.delete_node(path)


def test_expiry_keeps_tombstone_but_removes_content(shared):
    service, root = shared
    (root / 'scan.txt').write_text('retained')
    settle(service, root)
    before = service.registry.get_file_by_path('Scans/scan.txt')
    service.delete_node(before.path)
    bridge = service.shared_folders
    bridge.purge(service, bridge.shares[0])
    assert service.storage.exists(before.storage_key)
    assert service.list_trash()['count'] == 1
    with service.registry._connect() as conn:
        conn.execute('UPDATE cloud_files SET deleted_at=? WHERE id=?',
                     ((datetime.now(timezone.utc) - timedelta(days=15)).isoformat(), before.id))
    with bridge.connect() as conn:
        conn.execute('UPDATE operations SET expires=?', (time.time() - 1,))
    bridge.purge(service, bridge.shares[0])
    assert not service.storage.exists(before.storage_key)
    assert service.registry.get_file_by_path(before.path).deleted_at
    assert service.list_trash()['count'] == 0
    assert not list((root / '.rag-cloud').glob('*/old'))
    with pytest.raises(RuntimeError, match='expired'):
        service.restore_node(before.path)


def test_failed_mutation_fences_share_and_keeps_backup(shared, monkeypatch):
    service, root = shared
    (root / 'scan.txt').write_text('keep me')
    settle(service, root)
    monkeypatch.setattr(service.registry, 'delete_file', lambda *a: (_ for _ in ()).throw(RuntimeError('DB failure')))
    with pytest.raises(RuntimeError, match='DB failure'):
        service.delete_node('Scans/scan.txt')
    assert next((root / '.rag-cloud').glob('*/old')).read_text() == 'keep me'
    with pytest.raises(RuntimeError, match='recovery required'):
        service.shared_folders.scan(service, service.shared_folders.shares[0])


def test_restore_folder_does_not_resurrect_earlier_deleted_children(shared):
    service, root = shared
    (root / 'team').mkdir()
    (root / 'team' / 'old.txt').write_text('old')
    (root / 'team' / 'new.txt').write_text('new')
    settle(service, root)
    service.delete_node('Scans/team/old.txt')
    service.delete_node('Scans/team')
    service.restore_node('Scans/team')
    assert not (root / 'team' / 'old.txt').exists()
    assert service.registry.get_file_by_path('Scans/team/old.txt').deleted_at
    assert (root / 'team' / 'new.txt').exists()


def test_cloud_overwrite_and_immediate_rename(shared, tmp_path):
    service, root = shared
    source = tmp_path / 'data.txt'
    source.write_text('one')
    service.upload_file(parent_path='Scans', filename='scan.txt', source_path=str(source))
    source.write_text('two')
    service.upload_file(parent_path='Scans', filename='scan.txt', source_path=str(source))
    service.move_node(source_path='Scans/scan.txt', dest_parent_path='Scans', new_name='new.txt')
    assert (root / 'new.txt').read_text() == 'two'
    assert any(p.read_text() == 'one' for p in (root / '.rag-cloud').glob('*/old'))


def test_partial_enumeration_cannot_propagate_deletions(shared, monkeypatch):
    service, root = shared
    (root / 'scan.txt').write_text('keep')
    settle(service, root)

    @contextmanager
    def broken_scandir(*args, **kwargs):
        def entries():
            yield from ()
            raise PermissionError('SMB ACL error')
        yield entries()

    monkeypatch.setattr(os, 'scandir', broken_scandir)
    with pytest.raises(PermissionError):
        service.shared_folders.scan(service, service.shared_folders.shares[0])
    assert not service.registry.get_file_by_path('Scans/scan.txt').deleted_at


def test_inventory_uses_cached_entry_metadata(shared, monkeypatch):
    service, root = shared
    (root / 'nested').mkdir()
    (root / 'nested' / 'scan.txt').write_text('cached metadata')
    original_lstat = Path.lstat

    def root_only_lstat(path, *args, **kwargs):
        assert path in (root, root / 'nested'), 'Files must use cached DirEntry.stat metadata'
        return original_lstat(path, *args, **kwargs)

    monkeypatch.setattr(Path, 'lstat', root_only_lstat)
    inventory = service.shared_folders._inventory(service.shared_folders.shares[0])
    assert set(inventory) == {'Scans/nested', 'Scans/nested/scan.txt'}
    assert inventory['Scans/nested/scan.txt'][1].st_size == len('cached metadata')


@pytest.mark.parametrize('mode,attributes', [(stat.S_IFLNK, 0), (stat.S_IFDIR, 0x400)])
def test_inventory_rejects_links_and_windows_reparse_points(shared, monkeypatch, mode, attributes):
    service, root = shared

    def entry_stat(*, follow_symlinks):
        assert follow_symlinks is False
        return SimpleNamespace(st_mode=mode, st_file_attributes=attributes)

    @contextmanager
    def redirected_scandir(path):
        yield iter([SimpleNamespace(name='redirect', path=str(root / 'redirect'), stat=entry_stat)])

    monkeypatch.setattr(os, 'scandir', redirected_scandir)
    with pytest.raises(RuntimeError, match='Redirected entry'):
        service.shared_folders._inventory(service.shared_folders.shares[0])


def test_storage_failure_does_not_remove_smb_original(shared, tmp_path, monkeypatch):
    service, root = shared
    (root / 'scan.txt').write_text('keep')
    settle(service, root)
    source = tmp_path / 'data.txt'
    source.write_text('changed')
    monkeypatch.setattr(service.storage, 'put_file', lambda *a: (_ for _ in ()).throw(RuntimeError('offline')))
    with pytest.raises(RuntimeError, match='offline'):
        service.upload_file(parent_path='Scans', filename='scan.txt', source_path=str(source))
    assert (root / 'scan.txt').read_text() == 'keep'
    service.shared_folders._ready(service.shared_folders.shares[0])


def test_purge_preserves_objects_referenced_outside_share(shared):
    service, root = shared
    (root / 'scan.txt').write_text('shared content')
    settle(service, root)
    node = service.registry.get_file_by_path('Scans/scan.txt')
    service.upload_file(filename='other.txt', source_path=str(root / 'scan.txt'))
    service.delete_node(node.path)
    with service.registry._connect() as conn:
        conn.execute('UPDATE cloud_files SET deleted_at=? WHERE id=?',
                     ((datetime.now(timezone.utc) - timedelta(days=15)).isoformat(), node.id))
    service.shared_folders.purge(service, service.shared_folders.shares[0])
    assert service.storage.exists(node.storage_key)
    assert service.registry.get_file_by_path('other.txt').storage_key == node.storage_key


def test_smb_inventory_does_not_block_independent_cloud_writes(shared, tmp_path):
    service, _ = shared
    bridge = service.shared_folders
    src = tmp_path / 'input.txt'
    src.write_bytes(b'local edits')
    def ordinary():
        service.create_folder(name='ordinary')
        result = service.upload_file(parent_path='ordinary', filename='copy.txt', source_path=str(src))
        service.delete_node(result['path'])
        return result['path']

    with ThreadPoolExecutor(1) as pool:
        with bridge.lock:
            path = pool.submit(ordinary).result(timeout=4)
    assert service.registry.get_file_by_path(path).deleted_at
    assert src.read_bytes() == b'local edits'


def test_gc_defers_while_ordinary_upload_publishes(shared):
    service, _ = shared
    bridge = service.shared_folders
    with bridge.connect() as conn:
        conn.execute("INSERT INTO garbage VALUES ('pending-key')")
    with ThreadPoolExecutor(1) as pool:
        with bridge.publish_lock:
            pool.submit(bridge.purge, service, bridge.shares[0]).result(timeout=4)
    with bridge.connect() as conn:
        assert conn.execute("SELECT storage_key FROM garbage").fetchone()[0] == 'pending-key'


def test_busy_share_fails_before_staging_or_changing_files(shared, monkeypatch):
    from filelock import Timeout
    from rag_catalog.core.cloud_drive.shared_folders import SharedWriteBusy

    service, root = shared
    bridge = service.shared_folders
    def busy():
        raise Timeout('test-lock')
    monkeypatch.setattr(bridge.lock, 'acquire', busy)
    with pytest.raises(SharedWriteBusy):
        service.create_folder(parent_path='Scans', name='not-yet')
    assert not list(root.iterdir())
    with bridge.connect() as conn:
        assert not conn.execute('SELECT 1 FROM operations LIMIT 1').fetchone()


def test_expiry_marker_before_registry_commit_is_recoverable(shared):
    service, root = shared
    (root / 'old.txt').write_text('old')
    settle(service, root)
    node = service.registry.get_file_by_path('Scans/old.txt')
    service.delete_node(node.path)
    past = (datetime.now(timezone.utc) - timedelta(days=20)).isoformat()
    with service.registry._connect() as conn:
        conn.execute('UPDATE cloud_files SET deleted_at=? WHERE id=?', (past, node.id))
    bridge = service.shared_folders
    with bridge.connect() as conn:
        conn.execute('INSERT INTO expired VALUES (?,?,?)', ('file', node.id, past))
    bridge.purge(service, bridge.shares[0])
    assert not service.storage.exists(node.storage_key)


def test_role_permission_applies_to_current_and_future_users(shared):
    service, root = shared
    folder = service.registry.get_folder_by_path('Scans')
    service.grant_permission(subject_type='role', subject_id='user', resource_type='folder',
                             resource_id=folder.id, access_level='editor')
    for username in ['veronika', 'future-user']:
        assert service.registry.user_can_access(username=username, role='user', path='Scans/file.txt', required_level='editor')
        assert not service.registry.user_can_access(username=username, role='user', path='Other/file.txt', required_level='editor')


def test_delete_download_denied(shared):
    service, root = shared
    (root / 'scan.txt').write_text('secret')
    settle(service, root)
    service.delete_node('Scans/scan.txt')
    with pytest.raises(RuntimeError):
        service.get_download_descriptor('Scans/scan.txt')


def test_external_folder_delete_restores_whole_tree(shared):
    service, root = shared
    (root / 'folder' / 'nested').mkdir(parents=True)
    (root / 'folder' / 'nested' / 'scan.txt').write_text('restore together')
    settle(service, root)
    shutil.rmtree(root / 'folder')
    service.shared_folders.scan(service, service.shared_folders.shares[0])
    service.restore_node('Scans/folder')
    assert (root / 'folder' / 'nested' / 'scan.txt').read_text() == 'restore together'


def test_missing_delete_does_not_fence_share(shared):
    service, _ = shared
    with pytest.raises(RuntimeError, match='not found'):
        service.delete_node('Scans/missing.txt')
    service.shared_folders._ready(service.shared_folders.shares[0])


def test_excluded_entry_is_not_published(shared):
    service, root = shared
    (root / 'probe').mkdir()
    (root / 'probe' / 'private.txt').write_text('not published')
    other = CloudDriveService(registry=service.registry, storage=service.storage, shared_folders=[
        {'path': 'Scans', 'source_path': str(root), 'exclude_names': ['probe']}])
    other.shared_folders.scan(other, other.shared_folders.shares[0])
    assert service.registry.get_folder_by_path('Scans/probe') is None
    with pytest.raises(RuntimeError, match='excluded'):
        other.create_folder(parent_path='Scans/probe', name='child')
