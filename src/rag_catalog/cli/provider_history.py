"""Build a recovery sidecar for old object keys. Never open the live registry."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from rag_catalog.cli.cloud_drive import _safe_object_relative_path, _sha256_file


def _load(root: Path):
    raw = (root / 'manifest.json').read_bytes()
    manifest = json.loads(raw)
    if manifest.get('kind') != 'rag-catalog-s3-provider-backup':
        raise ValueError('Not a provider backup')
    return manifest, hashlib.sha256(raw).hexdigest()


def _within(base: Path, key: str) -> Path:
    path = (base / _safe_object_relative_path(key)).resolve()
    if not path.is_relative_to(base):
        raise ValueError('Recovery path outside backup')
    return path


def _legacy_candidates(older, manifest, needed):
    for base in older:
        base = base.resolve(strict=True)
        other, _ = _load(base)
        if any(other.get(k) != manifest.get(k) for k in ('bucket', 'endpoint')):
            raise ValueError('Previous snapshot is from a different provider')
        for item in other['objects']:
            pair = item['sha256'], item['size_bytes']
            if pair in needed:
                yield pair, _within(base / 'objects', item['storage_key'])


def _expired_markers(snapshot, manifest):
    entry = next((e for e in manifest['state_files'] if e['name'] == 'shared_db'), None)
    if entry:
        path = _within(snapshot, entry['archive_path'])
        checksum = entry['sha256']
    elif (snapshot / 'supplement/checksums.json').is_file():
        checks = json.loads((snapshot / 'supplement/checksums.json').read_text(encoding='utf-8'))
        checksum = checks['shared_db']['sha256']
        path = _within(snapshot, 'supplement/shared_db.sqlite3')
    else:
        return set()
    if _sha256_file(path) != checksum:
        raise ValueError('Shared-folder journal checksum mismatch')
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        return set(db.execute("SELECT id,deleted_at FROM expired WHERE kind='file'"))


def collect(snapshot: Path, *, older=(), local=None, digest_dir=None, max_bytes=128 * 1024**2, revision=1):
    snapshot = snapshot.resolve(strict=True)
    if not isinstance(revision, int) or revision < 1:
        raise ValueError('Revision must be positive')
    target = snapshot / ('history-recovery' if revision == 1 else f'history-recovery-{revision}')
    if target.exists():
        raise FileExistsError('History supplement already exists')
    manifest, manifest_hash = _load(snapshot)
    state = next(item for item in manifest['state_files'] if item['name'] == 'cloud_drive_db')
    registry = _within(snapshot, state['archive_path'])
    if _sha256_file(registry) != state['sha256']:
        raise ValueError('Registry checksum mismatch')
    inventory = {item['storage_key']: (item['sha256'], item['size_bytes']) for item in manifest['objects']}
    by_digest = {pair: key for key, pair in inventory.items()}
    needed = {}
    references = []
    expired = _expired_markers(snapshot, manifest)
    excluded = 0
    with closing(sqlite3.connect(registry.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        db.execute('PRAGMA mmap_size=536870912')
        # A legacy path can identify more than one historical version.
        for table, condition in [('cloud_file_versions', ''), ('cloud_files', "WHERE deleted_at<>''")]:
            identity = 'id,deleted_at,current_version_id' if table == 'cloud_files' else 'NULL,NULL,NULL'
            for rowid, key, digest, size, ident, deleted, current in db.execute(
                f'SELECT rowid, storage_key, checksum, size_bytes, {identity} FROM {table} {condition}'
            ):
                if not key and not current and (ident, deleted) in expired:
                    excluded += 1
                    continue
                pair = digest, size
                if inventory.get(key) == pair:
                    continue
                replacement = by_digest.get(pair) if re.fullmatch('[a-f0-9]{64}', digest or '') else None
                references.append(dict(table=table, rowid=rowid, sha256=digest, size=size, object_key=replacement))
                if not replacement:
                    needed.setdefault(pair, set()).add(key)
                    if local:
                        sql = ('SELECT path FROM cloud_files WHERE rowid=?' if table == 'cloud_files' else
                               'SELECT f.path FROM cloud_file_versions v JOIN cloud_files f ON f.id=v.file_id '
                               'WHERE v.rowid=?')
                        logical = db.execute(sql, (rowid,)).fetchone()
                        if logical and logical[0]:
                            needed[pair].add(logical[0])
    recovered = set()
    total = 0

    def candidates():
        yield from _legacy_candidates(older, manifest, needed)
        if digest_dir:
            root = digest_dir.resolve(strict=True)
            for pair in needed:
                if pair not in recovered and re.fullmatch('[a-f0-9]{64}', pair[0] or ''):
                    yield pair, _within(root, pair[0])
        if local:
            root = local.resolve(strict=True)
            for pair, keys in needed.items():
                if pair not in recovered:
                    for key in keys:
                        if key:
                            yield pair, _within(root, key)

    with tempfile.TemporaryDirectory(dir=snapshot, prefix='.history-partial-') as tmp:
        output = Path(tmp)
        for pair, path in candidates():
            digest, size = pair
            if (pair in recovered or not re.fullmatch('[a-f0-9]{64}', digest or '') or
                    size < 0 or total + size > max_bytes or not path.is_file() or path.stat().st_size != size):
                continue
            with path.open('rb') as src:
                data = src.read(size + 1)
            if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
                continue
            with (output / digest).open('xb') as dest:
                dest.write(data)
            if _sha256_file(output / digest) != digest:
                raise ValueError('Recovery object checksum mismatch')
            recovered.add(pair)
            total += size
        for item in references:
            if (item['sha256'], item['size']) in recovered:
                item['supplement'] = item['sha256']
        counts = dict(alias_rows=sum(bool(r['object_key']) for r in references),
                      expired_rows=excluded,
                      rescued_objects=len(recovered), rescued_bytes=total,
                      unresolved_objects=len(needed) - len(recovered),
                      unresolved_rows=sum(not r['object_key'] and not r.get('supplement') for r in references))
        (output / 'map.json').write_text(json.dumps(dict(manifest_sha256=manifest_hash, counts=counts,
                                             references=references), ensure_ascii=False), encoding='utf-8')
        output.rename(target)
    return counts


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('snapshot', type=Path)
    parser.add_argument('--older', action='append', type=Path, default=[])
    parser.add_argument('--local', type=Path)
    parser.add_argument('--digest-dir', type=Path, help='Previously rescued objects named by SHA-256')
    parser.add_argument('--revision', type=int, default=1)
    args = parser.parse_args()
    print(json.dumps(collect(args.snapshot, older=args.older, local=args.local,
                             digest_dir=args.digest_dir, revision=args.revision)))
