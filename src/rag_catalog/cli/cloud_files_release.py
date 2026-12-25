"""Check the published release and explicitly request it for all eligible Windows drives."""
import argparse
import json
import re
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import urlopen

from rag_catalog.cli.cloud_drive import _sha256_file
from rag_catalog.core.client_diagnostics import CLOUD_FILES_VERSION, HEALTH_FRESH_SECONDS, ClientDiagnosticsDB
from rag_catalog.core.rag_core import load_config


def check_release(directory, public_url, port):
    url = urlsplit(public_url)
    if (url.scheme != 'https' or not url.hostname or url.username is not None
            or url.query or url.fragment or url.path not in ('', '/')):
        raise ValueError('Expected a public HTTPS origin')
    package = directory / 'RagCloudFiles.exe'
    digest = _sha256_file(package)
    checksum = package.with_suffix('.exe.sha256').read_text(encoding='ascii').split()
    if not package.stat().st_size or not checksum or checksum[0].lower() != digest:
        raise ValueError('Package verification failed')
    expected = {
        'cloud_files_version': CLOUD_FILES_VERSION, 'cloud_files_channel': 'stable',
        'cloud_files_sha256': digest, 'cloud_files_size_bytes': package.stat().st_size,
        'has_cloud_files_exe': True,
        'cloud_files_download_url': f'/api/cloud-drive/sync/client-download?format=cloud-files-exe&v={CLOUD_FILES_VERSION}',
    }
    mismatches = []
    for origin in (f'http://127.0.0.1:{port}', public_url.rstrip('/')):
        endpoint = origin + '/api/sync-client/version'
        with urlopen(endpoint, timeout=8) as response:
            if response.status != 200 or response.url != endpoint:
                raise ValueError('Unexpected response for release manifest')
            manifest = json.loads(response.read(65536))
        if not isinstance(manifest, dict) or any(manifest.get(k) != v for k, v in expected.items()):
            mismatches.append(origin)
    if mismatches:
        raise ValueError(f'Expected verified stable {CLOUD_FILES_VERSION} at {", ".join(mismatches)}')


def _parts(version):
    if not re.fullmatch(r'\d+\.\d+\.\d+', version):
        raise ValueError('Invalid client version')
    return tuple(map(int, version.split('.')))


def _readonly(path):
    return closing(sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=3))


def rollout(cfg, *, apply=False):
    desired = _parts(CLOUD_FILES_VERSION)
    counts = Counter()
    store = None
    with _readonly(cfg['cloud_drive_db_path']) as drive, _readonly(cfg['users_db_path']) as users, \
            _readonly(str(cfg['cloud_drive_db_path']) + '.diagnostics.sqlite3') as diagnostics:
        active = {row[0] for row in users.execute("SELECT username FROM users WHERE status='active'")}
        for cid, username, platform, status in drive.execute(
                'SELECT id, username, platform, status FROM cloud_sync_clients'):
            if platform != 'windows-cfapi' or status not in ('online', 'offline') or username not in active:
                counts['excluded'] += 1
                continue
            counts['eligible'] += 1
            health = diagnostics.execute(
                'SELECT app_version, last_seen_at FROM client_health WHERE client_id=?', (cid,)).fetchone()
            update = diagnostics.execute(
                'SELECT target_version, reported_version, completed_at FROM client_updates WHERE client_id=?',
                (cid,)).fetchone()
            fresh = health and 0 <= time.time() - health[1] <= HEALTH_FRESH_SECONDS
            counts['online' if fresh else 'unconfirmed'] += 1
            try:
                current = _parts(health[0]) if health else ()
                target = _parts(update[0]) if update else ()
                reported = _parts(update[1]) if update and update[1] else ()
            except ValueError:
                counts['unknown_version'] += 1
                continue
            if max(current, target, reported) > desired:
                counts['newer'] += 1
            elif current == desired:
                counts['confirmed' if fresh else 'last_seen_on_release'] += 1
            elif target == desired and not update[2]:
                counts['pending'] += 1
            elif reported == desired:
                counts['awaiting_heartbeat'] += 1
            elif not apply:
                counts['would_request'] += 1
            else:
                if store is None:
                    store = ClientDiagnosticsDB.from_config(cfg)
                store.request_update(cid, 'cli:cloud-files-release', CLOUD_FILES_VERSION)
                counts['requested'] += 1
    return dict(counts)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--public-url', required=True)
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--apply', choices=[CLOUD_FILES_VERSION], help='Explicitly request this release')
    args = parser.parse_args(argv)
    directory = Path(__file__).resolve().parents[3] / 'packaging' / 'dist' / 'cloud-files' / CLOUD_FILES_VERSION
    try:
        check_release(directory, args.public_url, args.port)
    except (OSError, ValueError) as error:
        print(f'Release check failed: {error}. No updates requested.')
        return 1
    counts = rollout(load_config(), apply=bool(args.apply))
    print(json.dumps({'version': CLOUD_FILES_VERSION, **counts}, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
