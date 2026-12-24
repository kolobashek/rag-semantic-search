import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

from rag_catalog.cli.provider_history import collect


def test_history_collect_keeps_separate_versions_of_same_key_and_skips_mismatch(tmp_path: Path):
    root, old, local = (tmp_path / name for name in ('new', 'old', 'local'))
    for path in (root, old, local):
        path.mkdir()
    def entry(key, data):
        return dict(storage_key=key, sha256=hashlib.sha256(data).hexdigest(), size_bytes=len(data))
    meta = dict(kind='rag-catalog-s3-provider-backup', bucket='test', endpoint='local')
    registry = root / 'registry.db'
    db = sqlite3.connect(registry)
    db.execute('create table cloud_file_versions(storage_key,checksum,size_bytes,file_id)')
    db.execute('create table cloud_files(storage_key,checksum,size_bytes,deleted_at,id,current_version_id,path)')
    for data in (b'old', b'new', b'new', b'bad'):
        db.execute('insert into cloud_file_versions values(?,?,?,?)', ('shared', hashlib.sha256(data).hexdigest(), 3, 'v1'))
    db.execute('insert into cloud_files values(?,?,?,?,?,?,?)', ('trash', hashlib.sha256(b'del').hexdigest(), 3, 'y', 'id', 'v', 'renamed'))
    db.execute("insert into cloud_files values('', 'gone', 1, 'y', 'expired', '', 'gone.txt')")
    db.commit()
    db.close()
    checksum = hashlib.sha256(registry.read_bytes()).hexdigest()
    state = dict(name='cloud_drive_db', archive_path='registry.db', sha256=checksum)
    shared = root / 'shared.db'
    db = sqlite3.connect(shared)
    db.execute('create table expired(kind,id,deleted_at)')
    db.execute("insert into expired values('file','expired','y')")
    db.commit()
    db.close()
    marker = dict(name='shared_db', archive_path='shared.db', sha256=hashlib.sha256(shared.read_bytes()).hexdigest())
    manifest = dict(**meta, objects=[entry('live', b'new')], state_files=[state, marker])
    (root / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
    (old / 'manifest.json').write_text(json.dumps(dict(**meta, objects=[entry('legacy', b'old')])), encoding='utf-8')
    (old / 'objects').mkdir()
    (old / 'objects/legacy').write_bytes(b'old')
    (local / 'shared').write_bytes(b'xxx')
    (local / 'renamed').write_bytes(b'del')
    stats = collect(root, older=[old], local=local)
    assert stats == dict(alias_rows=2, expired_rows=1, rescued_objects=2, rescued_bytes=6, unresolved_objects=1, unresolved_rows=1)
    assert checksum == hashlib.sha256(registry.read_bytes()).hexdigest()
    sidecar = root / 'history-recovery'
    rows = json.loads((sidecar / 'map.json').read_text(encoding='utf-8'))['references']
    assert [r['object_key'] for r in rows].count('live') == 2
    assert {(sidecar / r['supplement']).read_bytes() for r in rows if 'supplement' in r} == {b'old', b'del'}
    with pytest.raises(FileExistsError):
        collect(root)
    # A previous supplement can restore legacy keys, but a digest filename alone is not proof.
    (sidecar / hashlib.sha256(b'bad').hexdigest()).write_bytes(b'xxx')
    assert collect(root, digest_dir=sidecar, revision=2) == stats
    assert not (root / 'history-recovery-2' / hashlib.sha256(b'bad').hexdigest()).exists()
