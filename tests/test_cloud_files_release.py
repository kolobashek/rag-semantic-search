import hashlib
import json
import sqlite3
from io import BytesIO

import pytest

from rag_catalog.cli import cloud_files_release as release
from rag_catalog.core.client_diagnostics import CLOUD_FILES_VERSION as VERSION
from rag_catalog.core.client_diagnostics import ClientDiagnosticsDB


def test_package_must_match_local_and_public_manifest(tmp_path, monkeypatch):
    payload = b'fixture'
    digest = hashlib.sha256(payload).hexdigest()
    package = tmp_path / 'RagCloudFiles.exe'
    package.write_bytes(payload)
    package.with_suffix('.exe.sha256').write_text(digest)
    remote = 'https://office.example'
    wrong = set()

    def get(url, timeout):
        manifest = {
            'cloud_files_version': VERSION, 'cloud_files_channel': 'stable',
            'cloud_files_sha256': '' if url.split('/api')[0] in wrong else digest,
            'cloud_files_size_bytes': len(payload), 'has_cloud_files_exe': True,
            'cloud_files_download_url': f'/api/cloud-drive/sync/client-download?format=cloud-files-exe&v={VERSION}',
        }
        stream = BytesIO(json.dumps(manifest).encode())
        stream.status, stream.url = 200, url
        return stream

    monkeypatch.setattr(release, 'urlopen', get)
    release.check_release(tmp_path, remote, 8080)
    for origin in [remote, 'http://127.0.0.1:8080']:
        wrong.add(origin)
        with pytest.raises(ValueError, match='Expected verified stable'):
            release.check_release(tmp_path, remote, 8080)
        wrong.clear()
    package.write_bytes(b'changed')
    with pytest.raises(ValueError, match='verification failed'):
        release.check_release(tmp_path, remote, 8080)


def test_failed_checks_never_open_fleet(monkeypatch):
    def fail(*args):
        raise ValueError('incomplete manifest')

    monkeypatch.setattr(release, 'check_release', fail)
    monkeypatch.setattr(release, 'load_config', lambda: pytest.fail('must not open databases'))
    assert release.main(['--public-url', 'https://office.example', '--apply', VERSION]) == 1


def test_release_only_targets_supported_drives_of_active_users(tmp_path):
    db = tmp_path / 'registry.db'
    cfg = {'cloud_drive_db_path': str(db), 'users_db_path': str(db)}
    with sqlite3.connect(db) as conn:
        conn.executescript("""
        CREATE TABLE users(username, status);
        INSERT INTO users VALUES ('user','active'),('blocked','blocked');
        CREATE TABLE cloud_sync_clients(id,username,platform,status);
        INSERT INTO cloud_sync_clients VALUES
          ('legacy','user','Windows','offline'), ('removed','user','windows-cfapi','revoked'),
          ('disabled','blocked','windows-cfapi','online'), ('current','user','windows-cfapi','online'),
          ('new','user','windows-cfapi','online'), ('old','user','windows-cfapi','online'),
          ('offline','user','windows-cfapi','offline'), ('unknown','user','windows-cfapi','online');
        """)
    store = ClientDiagnosticsDB.from_config(cfg)
    for cid, version in [('current', VERSION), ('old', '0.6.18'), ('unknown', 'invalid')]:
        store.heartbeat(cid, app_version=version, phase='running', state='Syncing', last_error='')
    store.request_update('new', 'operator', '99.0.0')
    before = release.rollout(cfg)
    assert before == dict(excluded=3, eligible=5, online=3, unconfirmed=2, confirmed=1,
                          newer=1, would_request=2, unknown_version=1)
    assert not store.read_update('old')
    assert release.rollout(cfg, apply=True)['requested'] == 2
    assert release.rollout(cfg, apply=True)['pending'] == 2
    assert store.read_update('new')['target_version'] == '99.0.0'
    assert store.read_update('offline')['target_version'] == VERSION
    for client in ('disabled', 'legacy', 'removed', 'current', 'unknown'):
        assert not store.read_update(client)
    store.poll_update('old', VERSION)
    assert release.rollout(cfg, apply=True)['awaiting_heartbeat'] == 1
    store.heartbeat('old', app_version=VERSION, phase='running', state='UpToDate', last_error='')
    assert release.rollout(cfg, apply=True)['confirmed'] == 2
