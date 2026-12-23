import os
from pathlib import Path

import pytest
from qdrant_client import QdrantClient, models

from rag_catalog.core.cloud_drive.registry import CloudDriveRegistryDB
from rag_catalog.core.cloud_drive.service import CloudDriveService
from rag_catalog.core.cloud_drive.storage import LocalStorageAdapter
from rag_catalog.core.distributions import DISTRIBUTIONS_ROOT
from rag_catalog.core.index_state_db import IndexStateDB

TOOLS = f'{DISTRIBUTIONS_ROOT}/Утилиты'


@pytest.fixture
def drive(tmp_path):
    registry = CloudDriveRegistryDB(str(tmp_path / 'registry.db'))
    registry.ensure_root_folder(root_name='Обмен')
    registry.ensure_import_folder(path=TOOLS)
    return CloudDriveService(registry=registry, storage=LocalStorageAdapter(str(tmp_path / 'storage')))


def unexpected(*args, **kwargs):
    pytest.fail('A metadata-only file triggered content processing')


@pytest.mark.parametrize(('folder', 'name', 'create_id'), [
    (DISTRIBUTIONS_ROOT, 'installer.exe', ''),
    (TOOLS, 'guide.pdf', 'delivery-id'),
    (TOOLS, 'setup.zip', ''),
])
def test_upload_stores_bytes_and_metadata_without_indexing(drive, tmp_path, monkeypatch, folder, name, create_id):
    monkeypatch.setattr('rag_catalog.core.cloud_drive.service.check_incoming', unexpected)
    source = tmp_path / name
    source.write_bytes(b'example file')
    params = dict(parent_path=folder, filename=name, source_path=str(source), create_id=create_id)
    uploaded = drive.upload_file(**params)
    assert drive.upload_file(**params)['id'] == uploaded['id']
    assert uploaded['content_integrity'] == 'not_applicable'
    assert uploaded['size_bytes'] == source.stat().st_size
    descriptor = drive.get_download_descriptor(uploaded['path'])
    assert Path(descriptor['file_path']).read_bytes() == source.read_bytes()
    with pytest.raises(RuntimeError, match='Дистрибутивы'):
        drive.enqueue_reindex(uploaded['path'])
    assert drive.registry.list_jobs() == []


def test_rename_delete_restore_within_library_never_queue_content_jobs(drive, tmp_path):
    source = tmp_path / 'package.zip'
    source.write_bytes(b'example')
    uploaded = drive.upload_file(parent_path=DISTRIBUTIONS_ROOT, filename=source.name, source_path=str(source))
    moved = drive.move_node(source_path=uploaded['path'], dest_parent_path=TOOLS, new_name='renamed.zip')
    drive.delete_node(moved['path'])
    drive.restore_node(moved['path'])
    drive.delete_node(TOOLS)
    drive.restore_node(TOOLS)
    drive.move_node(source_path=TOOLS, dest_parent_path=DISTRIBUTIONS_ROOT, new_name='Архив')
    with pytest.raises(RuntimeError, match='Дистрибутивы'):
        drive.move_node(source_path=DISTRIBUTIONS_ROOT, new_name='Обычная папка')
    assert drive.registry.list_jobs() == []


@pytest.mark.parametrize('whole_folder', [False, True])
def test_move_in_clears_old_index_and_skips_pending_job_then_move_out_reindexes(
    drive, tmp_path, monkeypatch, whole_folder,
):
    folder = 'Документы'
    drive.create_folder(name=folder)
    source = tmp_path / 'manual.txt'
    source.write_bytes(b'example')
    uploaded = drive.upload_file(parent_path=folder, filename=source.name, source_path=str(source))
    state = IndexStateDB(str(tmp_path / 'index_state.db'))
    state_key = f"cloud:{uploaded['id']}"
    state.upsert_many([{'full_path': state_key, 'stage': 'content', 'cloud_file_id': uploaded['id']}])
    old_job, = drive.registry.list_pending_jobs()
    moved = drive.move_node(source_path=folder if whole_folder else uploaded['path'], dest_parent_path=TOOLS)
    with pytest.raises(RuntimeError, match='Дистрибутивы'):
        drive.retry_job(old_job.id)

    client = QdrantClient(':memory:')
    client.create_collection('catalog', vectors_config=models.VectorParams(size=1, distance=models.Distance.DOT))
    client.upsert('catalog', [
        models.PointStruct(id=1, vector=[1.0], payload={'cloud_file_id': uploaded['id']}),
        models.PointStruct(id=2, vector=[1.0], payload={'cloud_file_id': 'other'}),
    ])
    with monkeypatch.context() as effects:
        effects.setattr(drive, '_resolve_reindex_target_path', unexpected)
        effects.setattr(drive, '_build_shared_reindex_indexer', unexpected)
        effects.setattr(drive, '_run_indexer_for_file', unexpected)
        effects.setattr('rag_catalog.core.qdrant_connection.create_qdrant_client', lambda **kw: client)
        done = drive.run_pending_reindex_jobs(index_config={'qdrant_db_path': str(tmp_path)})
    assert [job.job_type for job in done] == ['reindex', 'cleanup']
    assert all(job.status == 'completed' for job in done)
    assert done[0].progress['skip_reason'] == 'metadata_only'
    assert [row.id for row in client.scroll('catalog')[0]] == [2]
    client.close()
    assert state.get_entry(state_key) is None

    drive.move_node(source_path=moved['path'], dest_parent_path='' if whole_folder else folder)
    reindex, = drive.registry.list_pending_jobs()
    assert reindex.job_type == 'reindex'
    assert reindex.payload['path'] == uploaded['path']


def test_source_import_and_reconcile_keep_versions_without_processing(drive, tmp_path, monkeypatch):
    monkeypatch.setattr('rag_catalog.core.cloud_drive.service.check_incoming', unexpected)
    source = tmp_path / 'guide.pdf'
    path = f'{TOOLS}/{source.name}'
    source.write_bytes(b'old')
    os.utime(source, (1700000000, 1700000000))
    drive.import_missing_file_from_source(path=path, source_path=str(source), apply=True)
    source.write_bytes(b'new')
    os.utime(source, (1700000060, 1700000060))
    result = drive.reconcile_file_from_source(path=path, source_path=str(source), apply=True)
    assert result['action'] == 'updated'
    assert len(drive.registry.list_file_versions(path=path)) == 2
    assert drive.registry.list_jobs() == []


def test_import_bootstrap_and_coverage_skip_library_even_for_supported_formats(drive, tmp_path, monkeypatch):
    monkeypatch.setattr('rag_catalog.core.cloud_drive.service.check_incoming', unexpected)
    monkeypatch.setattr(drive, '_is_reindex_material_available', unexpected)
    source = tmp_path / 'incoming'
    source.mkdir()
    (source / 'guide.pdf').write_bytes(b'example')
    result = drive.import_from_folder(source_path=str(source), target_path=TOOLS)
    assert result['imported_files'] == 1
    assert result['queued_reindex'] == 0

    catalog = tmp_path / 'catalog'
    (catalog / DISTRIBUTIONS_ROOT).mkdir(parents=True)
    (catalog / DISTRIBUTIONS_ROOT / 'image.png').write_bytes(b'example')
    drive.bootstrap_from_catalog(str(catalog), import_files=True)
    index = str(tmp_path / 'index_state.db')
    IndexStateDB(index)
    coverage = drive.get_index_coverage(index_state_db_path=index)
    assert coverage['registry_files'] == coverage['metadata_only'] == 2
    assert coverage['indexable_registry_files'] == coverage['missing'] == 0
    assert coverage['coverage_pct'] == 100
    assert drive.enqueue_index_coverage_repair(index_state_db_path=index)['candidates'] == 0
    assert drive.quarantine_unavailable_index_coverage(index_state_db_path=index, dry_run=False)['quarantined'] == 0
    assert drive.registry.list_jobs() == []
