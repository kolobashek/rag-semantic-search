"""Read-only evidence for missing bridge paths, independent of exchange decisions."""
from __future__ import annotations

import stat
import time
from collections import Counter, defaultdict
from pathlib import Path

from .disk_folders import FolderMatches
from .storage import compute_file_checksum

# A scheduled poll must not hydrate an entire virtual drive. Unchecked paths
# retain their original status; the next poll can reuse recent hash evidence.
MAX_READ_BYTES = 192 * 1024 * 1024
MAX_READ_FILES = 1024
MAX_SECONDS = 10
CACHE_SECONDS = 3600

LABELS = {'source_missing_review': 'source_elsewhere', 'source_deleted': 'source_deleted_elsewhere'}


def _identity(path: Path, expected: str) -> str:
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or getattr(info, 'st_file_attributes', 0) & 0x400
            or f'{info.st_size}:{info.st_mtime_ns}' != expected):
        raise RuntimeError('Source changed during comparison')
    return f'{expected}:{info.st_ino}:{info.st_ctime_ns}'


class DiskMatches:
    """Compare across successfully inventoried mappings, never across personal folders."""

    def __init__(self):
        self.missing = defaultdict(Counter)
        self.names = set()
        self.folders = FolderMatches()
        self.available = []
        self.stats = Counter()

    def observe(self, binding, relative, signature, row, outcome):
        key = binding, relative.casefold()
        if signature:
            self.folders.files[key] = int(signature.partition(':')[0])
        elif outcome != 'cloud_deleted':
            # Unknown or empty files must block a whole-tree match.
            self.folders.absent[key] = None
        if outcome in LABELS:
            if row and row['size_bytes'] > 0 and row['checksum']:
                identity = row['size_bytes'], row['checksum']
                self.missing[identity][outcome] += 1
                self.folders.absent[key] = identity
                self.names.add((row['size_bytes'], key[1].rsplit('/', 1)[-1]))
        elif signature and outcome in {'verified', 'matched_metadata', 'exported', 'imported'}:
            # Imports may have replaced the version from the pre-exchange snapshot.
            digest = row['checksum'] if row and outcome != 'imported' else None
            self.available.append((key, relative, signature, digest))

    def classify(self, bridge, report, sources, safe_child):
        if not self.missing or report['errors']:
            return
        started = time.monotonic()
        now = time.time()
        trees = self.folders.candidates() if self.folders.missing else {}
        required = {key for options in trees.values() for expected in options for key in expected}
        remaining = Counter(size for size, _ in self.missing)
        preferred, structural, named, fallback = [], [], [], []
        for candidate in self.available:
            key, _, _, digest = candidate
            size = self.folders.files[key]
            if size not in remaining:
                continue
            if (size, digest) in self.missing:
                preferred.append(candidate)
            elif key in required:
                structural.append(candidate)
            elif (size, key[1].rsplit('/', 1)[-1]) in self.names:
                named.append(candidate)
            else:
                fallback.append(candidate)

        with bridge.connect() as db:
            cache = {(r['binding'], r['relative']): r for r in db.execute(
                'SELECT * FROM disk_hashes WHERE checked_at BETWEEN ? AND ?', (now - CACHE_SECONDS, now))}
        updates = []
        confirmed = set()

        def verify(binding, relative, signature, size):
            try:
                path = safe_child(sources[binding], relative)
                identity = _identity(path, signature)
                old = cache.get((binding, relative))
                if old and old['identity'] == identity:
                    self.stats['cached'] += 1
                    return old['digest']
                if (self.stats['bytes'] + size > MAX_READ_BYTES or self.stats['files'] >= MAX_READ_FILES
                        or time.monotonic() - started >= MAX_SECONDS):
                    self.stats['deferred'] += 1
                    return None
                self.stats['files'] += 1
                self.stats['bytes'] += size
                value = compute_file_checksum(path)
                if _identity(safe_child(sources[binding], relative), signature) != identity:
                    raise RuntimeError('Unstable checksum')
                updates.append((binding, relative, identity, value, now))
                return value
            except (OSError, RuntimeError, ValueError):
                self.stats['unreadable'] += 1
                return None

        # A registry digest is a hint, not a filter: even stable size and mtime
        # can conceal different bytes. Check all remaining same-size candidates.
        digests = {}
        different_hint = set()
        matched_hint = set()
        for batch in (preferred, structural, named, fallback):
            for key, relative, signature, hint in batch:
                size = self.folders.files[key]
                if key not in required and not remaining[size] and (size, hint) not in different_hint:
                    continue
                digest = verify(key[0], relative, signature, size)
                if not digest:
                    continue
                if key in required:
                    digests[key] = digest
                identity = size, digest
                if identity not in self.missing:
                    continue
                if not hint or hint == digest:
                    matched_hint.add(identity)
                    different_hint.discard(identity)
                elif identity not in matched_hint:
                    different_hint.add(identity)
                if identity not in confirmed:
                    confirmed.add(identity)
                    remaining[size] -= 1
        if updates:
            with bridge.connect() as db:
                db.executemany('''INSERT INTO disk_hashes VALUES (?,?,?,?,?)
                    ON CONFLICT(binding,relative) DO UPDATE SET identity=excluded.identity,
                    digest=excluded.digest,checked_at=excluded.checked_at''', updates)

        # Only the report changes. Keeping the original outcome in entries is
        # essential: even a vanished match must never resurrect a removed file.
        for key in confirmed:
            for outcome, count in self.missing.get(key, {}).items():
                report['counts'][outcome] -= count
                report['counts'][LABELS[outcome]] += count
        if different_hint:
            self.stats['different_hint'] = sum(sum(self.missing[k].values()) for k in different_hint)
        self.folders.classify(trees, digests, report['counts'])
        report['content_check'] = dict(self.stats)
