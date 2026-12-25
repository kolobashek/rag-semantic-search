"""Fast path for completed scanner output. The periodic SMB inventory remains authoritative."""
import logging
import os
import shutil
import tempfile
import threading
import time
from collections import deque
from contextlib import contextmanager
from pathlib import Path

from filelock import Timeout

from .shared_folders import PRIVATE, clean_path
from .storage import compute_file_checksum

log = logging.getLogger(__name__)
MOUNT = 'Сканы'
EXTENSIONS = {'.pdf', '.jpg', '.jpeg', '.png', '.tif', '.tiff', '.bmp'}
QUIET = 1.5
LOCK_RETRY_WINDOW = 15 * 60


class Arrivals:
    def __init__(self):
        self.lock = threading.Lock()
        self.events = deque(maxlen=512)
        self._cursor = 0

    def cursor(self):
        with self.lock:
            self._cursor = max(time.monotonic_ns(), self._cursor)
            return self._cursor

    def publish(self, path):
        with self.lock:
            # Windows may return the same clock tick for a read and a later
            # publish. Every new event must follow the last observable cursor.
            self._cursor = max(time.monotonic_ns(), self._cursor + 1)
            self.events.append((self._cursor, path))

    def read(self, since):
        with self.lock:
            now = self._cursor = max(time.monotonic_ns(), self._cursor)
            paths = list(dict.fromkeys(p for at, p in self.events if since < at <= now))
            return now, paths


arrivals = Arrivals()


def scan_path(share, physical):
    try:
        parts = Path(physical).relative_to(share.root).parts
        if not parts or Path(parts[-1]).suffix.lower() not in EXTENSIONS:
            return None
        excluded = {PRIVATE, *(name.casefold() for name in share.exclude_names)}
        if any(part.casefold() in excluded or part.startswith(('~', '.')) for part in parts):
            return None
        return clean_path('/'.join((share.path, *parts)))
    except (ValueError, RuntimeError):
        return None


def notify_inventory_import(share, physical):
    if share.path == MOUNT:
        logical = scan_path(share, physical)
        if logical:
            arrivals.publish(logical)


@contextmanager
def read_finished(path):
    """Windows/SMB sharing refuses an existing writer and denies writes/rename until release."""
    import _winapi
    import msvcrt

    handle = _winapi.CreateFile(str(path), 0x80000000, 1, 0, 3, 0x80, 0)
    try:
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except BaseException:
        _winapi.CloseHandle(handle)
        raise
    with os.fdopen(fd, 'rb') as stream:
        yield stream


def import_arrival(service, share, logical):
    bridge = service.shared_folders
    with bridge.lock.acquire(timeout=0.15, poll_interval=0.025):
        bridge._ready(share)
        src = share.physical(logical)
        if scan_path(share, src) != logical:
            return
        with read_finished(src) as stream:
            st = os.fstat(stream.fileno())
            if not st.st_size:
                return False
            if st.st_size > 64 * 1024**2:
                return
            node = service.registry.get_node_by_path(logical)
            if node and not node.deleted_at and node.size_bytes == st.st_size and node.source_mtime == st.st_mtime:
                arrivals.publish(logical)
                return
            if src.suffix.lower() == '.pdf':
                stream.seek(max(0, st.st_size - 1024))
                if b'%%EOF' not in stream.read():
                    return False
                stream.seek(0)
            with tempfile.TemporaryDirectory(prefix='rag-scan-') as tmp:
                snap = Path(tmp) / src.name
                with snap.open('xb') as f:
                    shutil.copyfileobj(stream, f)
                if snap.stat().st_size != st.st_size:
                    return False
                if not node or node.deleted_at or node.checksum != compute_file_checksum(snap):
                    parent, _, filename = logical.rpartition('/')
                    service._ensure_folder_path(parent)
                    service.upload_file.__wrapped__(service, parent_path=parent, filename=filename, source_path=str(snap))
                with service.registry._connect() as conn:
                    conn.execute('UPDATE cloud_files SET source_mtime=? WHERE path=?', (st.st_mtime, logical))
            arrivals.publish(logical)


def _process_pending(service, share, pending, guard):
    now = time.monotonic()
    with guard:
        work = [(p, queued) for p, (due, queued) in pending.items() if due <= now][:8]
        for path, _ in work:
            del pending[path]
    for path, queued in work:
        window = 45
        try:
            if import_arrival(service, share, path) is not False:
                continue
            reason = 'unfinished'
        except FileNotFoundError:
            continue
        except Timeout:
            # A busy share is not a failed scan. Let other notifications run
            # between attempts and keep the original deadline.
            window = LOCK_RETRY_WINDOW
            reason = 'share busy'
        except Exception as exc:
            reason = type(exc).__name__
        now = time.monotonic()
        if now - queued < window:
            with guard:
                if len(pending) < 1024:
                    pending.setdefault(path, (now + QUIET, queued))
        else:
            log.warning('Fast scan deferred to inventory: %s', reason)


def watch_scanner(config_loader, service_factory):
    if os.name != 'nt':
        return
    from watchdog.events import FileSystemEventHandler
    from watchdog.observers import Observer

    while True:
        observer = None
        try:
            cfg = config_loader()
            specs = cfg.get('cloud_drive_shared_folders') or []
            spec = next((x for x in specs if x.get('path') == MOUNT), None)
            if not cfg.get('cloud_drive_enabled') or not spec:
                time.sleep(30)
                continue
            service = service_factory(cfg)
            share = service.shared_folders.mount(MOUNT)
            pending = {}
            guard = threading.Lock()

            class Handler(FileSystemEventHandler):
                def on_any_event(self, event):
                    if event.is_directory or event.event_type not in ('created', 'modified', 'moved'):
                        return
                    logical = scan_path(share, event.dest_path if event.event_type == 'moved' else event.src_path)
                    if logical:
                        with guard:
                            if logical in pending or len(pending) < 1024:
                                now = time.monotonic()
                                pending[logical] = (now + QUIET, now)

            observer = Observer()
            observer.schedule(Handler(), str(share.root), recursive=True)
            observer.start()
            log.info('Fast scanner notifications enabled')
            last_check = time.monotonic()
            while observer.is_alive() and all(e.is_alive() for e in observer.emitters):
                time.sleep(0.25)
                now = time.monotonic()
                with guard:
                    has_work = any(due <= now for due, _ in pending.values())
                if has_work or now - last_check >= 30:
                    current = config_loader()
                    if (not current.get('cloud_drive_enabled') or spec not in (current.get('cloud_drive_shared_folders') or [])
                            or current.get('cloud_drive_db_path') != cfg.get('cloud_drive_db_path')):
                        break
                    last_check = now
                if has_work:
                    _process_pending(service, share, pending, guard)
        except Exception as exc:
            log.warning('Scanner notifications unavailable: %s; periodic inventory remains active', type(exc).__name__)
        finally:
            if observer is not None and observer.is_alive():
                observer.stop()
                observer.join(timeout=5)
        time.sleep(10)
