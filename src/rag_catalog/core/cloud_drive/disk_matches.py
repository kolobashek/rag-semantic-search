"""Read-only evidence for missing bridge paths, independent of exchange decisions."""
from __future__ import annotations

import stat
import time
from collections import Counter, defaultdict
from pathlib import Path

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
        self.available = []
        self.stats = Counter()

    def observe(self, binding, relative, signature, row, outcome):
        if outcome in LABELS:
            if row and row['size_bytes'] > 0 and row['checksum']:
                self.missing[row['size_bytes'], row['checksum']][outcome] += 1
        elif signature and outcome in {'verified', 'matched_metadata', 'exported', 'imported'}:
            # Imports may have replaced the version from the pre-exchange snapshot.
            digest = row['checksum'] if row and outcome != 'imported' else None
            self.available.append((binding, relative, signature, digest))

    def classify(self, bridge, report, sources, safe_child):
        if not self.missing or report['errors']:
            return
        started = time.monotonic()
        now = time.time()
        sizes = {size for size, _ in self.missing}
        options = defaultdict(list)
        fresh = []
        for binding, relative, signature, digest in self.available:
            size = int(signature.partition(':')[0])
            if digest is None and size in sizes:
                fresh.append((binding, relative, signature))
            elif (size, digest) in self.missing:
                options[size, digest].append((binding, relative, signature))

        with bridge.connect() as db:
            cache = {(r['binding'], r['relative']): r for r in db.execute(
                'SELECT * FROM disk_hashes WHERE checked_at BETWEEN ? AND ?', (now - CACHE_SECONDS, now))}
        updates = []
        confirmed = set()

        def verify(candidate):
            binding, relative, signature = candidate
            size = int(signature.partition(':')[0])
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

        for candidate in fresh:
            digest = verify(candidate)
            if digest:
                confirmed.add((int(candidate[2].partition(':')[0]), digest))
        for key, candidates in options.items():
            if key not in confirmed and any(verify(candidate) == key[1] for candidate in candidates):
                confirmed.add(key)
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
        report['content_check'] = dict(self.stats)
