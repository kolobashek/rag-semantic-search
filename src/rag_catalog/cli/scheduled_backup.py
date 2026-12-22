"""Run one guarded office backup during a local evening maintenance window."""
from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import psutil
from filelock import FileLock, Timeout

from rag_catalog.cli import cloud_drive

MIN_AVAILABLE_MIB = 4096


def run(cfg: dict, now: datetime) -> int:
    directory = Path(cfg.get('cloud_drive_backup_dir') or '')
    if not directory.is_absolute() or not directory.is_dir() or cfg.get('cloud_drive_storage') != 's3':
        raise ValueError('Missing configured provider backup directory or S3 storage')
    log = directory / 'scheduled-backup.jsonl'

    def record(event: str, **fields) -> None:
        with log.open('a', encoding='utf-8') as stream:
            stream.write(json.dumps({'at': datetime.now().astimezone().isoformat(timespec='seconds'),
                                     'event': event, **fields}) + '\n')

    if not 20 <= now.hour < 22:
        record('outside_window')
        return 3
    try:
        with FileLock(str(directory / '.scheduled-backup.lock'), timeout=0):
            # The other triggers are retries for a missed window, not separate backups.
            health = cloud_drive.cloud_drive_backup_freshness(cfg)
            # A daytime recovery copy must not replace the evening snapshot.
            if ((health.get('created_at') or '')[:13] in {f'{now:%Y-%m-%d}T20', f'{now:%Y-%m-%d}T21'}
                    and health.get('complete') and health.get('restore_drill_ok')):
                record('already_verified_today', status=health['status'])
                return 0 if health.get('ok') else 2
            available = psutil.virtual_memory().available // 2**20
            if available < MIN_AVAILABLE_MIB:
                record('memory_pressure', available_mib=available, minimum_mib=MIN_AVAILABLE_MIB)
                return 3
            try:
                with cloud_drive._index_backup_window(cfg):
                    pass
            except cloud_drive.IndexBackupBusy as exc:
                record('index_busy', resource=exc.resource)
                return 3
            # A failed or interrupted large transfer needs inspection, not a second
            # full copy every 30 minutes. Manual provider-cycle remains available.
            marker = directory / f'.scheduled-{now:%Y%m%d}.started'
            try:
                marker.touch(exist_ok=False)
            except FileExistsError:
                record('attempt_already_started')
                return 1
            record('starting', available_mib=available)
            try:
                result = cloud_drive._provider_cycle(cfg, argparse.Namespace(workers=1, reserve_gib=100, sample_size=25))
            except cloud_drive.IndexBackupBusy as exc:
                # Only this deferral is known to precede any object transfer.
                # Keep the marker for interrupted or otherwise failed copies.
                marker.unlink()
                record('index_busy', resource=exc.resource, stage='snapshot')
                return 3
            health = cloud_drive.cloud_drive_backup_freshness(cfg)
            record('finished', code=result, status=health['status'], objects=health.get('object_count'),
                   missing_state=health.get('missing_state'), history_complete=health.get('history_complete'),
                   history_stats=health.get('history_stats'))
            return result
    except Timeout:
        record('cycle_busy')
        return 3
    except (Exception, SystemExit) as exc:
        # Never persist raw exceptions: storage errors may include document paths.
        frame = exc.__traceback__
        while frame.tb_next:
            frame = frame.tb_next
        record('failed', error_type=type(exc).__name__,
               operation=frame.tb_frame.f_code.co_name, line=frame.tb_lineno)
        raise


def main() -> int:
    return run(cloud_drive.load_config(), datetime.now().astimezone())


if __name__ == '__main__':
    raise SystemExit(main())
