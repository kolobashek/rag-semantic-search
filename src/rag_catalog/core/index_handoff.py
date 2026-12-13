"""Read a local maintenance report without importing it into scheduler history."""
from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path


def _report(path: Path) -> dict:
    with path.open('rb') as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError('Oversized report')
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError('Invalid report')
    return data


def _local(value: str) -> Path:
    path = Path(value)
    if not path.is_absolute() or path.as_posix().startswith('//'):
        raise ValueError('Expected absolute local path')
    return path


def _stamp(value: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError('Missing timestamp')
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('Missing time zone')
    return stamp.astimezone()


def _quick_result(path: Path, cfg: dict, started: datetime, updated: datetime) -> str:
    # Only the small, dedicated worker journal. Never create/migrate the source
    # or consult the live catalogue. A running or partial pass is not a success.
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=0.1)) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        row = db.execute("""
            SELECT run_id, ts_started, ts_finished, total_files
              FROM index_runs
             WHERE rowid > (SELECT max(rowid) FROM index_runs) - 512
               AND collection_name=? AND catalog_path=?
               AND note GLOB 'stage=nightly_quick | *'
               AND status='completed' AND error_files=0 AND ts_finished<>''
             ORDER BY rowid DESC LIMIT 1
        """, (cfg['collection_name'], cfg['catalog_path'])).fetchone()
        if not row or not started <= _stamp(row[1]) <= _stamp(row[2]) <= updated:
            return ''
        phases = {r[0] for r in db.execute("""
            SELECT stage FROM index_stage_progress WHERE run_id=?
              AND stage IN ('metadata','small') AND status='completed'
              AND ts_finished<>'' AND error_files=0 AND processed_files=total_files LIMIT 2
        """, (row[0],))}
    if phases != {'metadata', 'small'}:
        return ''
    return f"метаданные и быстрый проход: {_stamp(row[2]):%d.%m %H:%M}, записей каталога: {int(row[3])}"


def external_index_status(cfg: dict, registration: Path, *, now: datetime | None = None) -> tuple[str, str]:
    """Return a separate admin chip and a summary; no command or PID is trusted."""
    now = now or datetime.now(timezone.utc)
    try:
        job = _report(registration)
    except FileNotFoundError:
        return '', ''
    except (OSError, ValueError):
        return 'Статус неизвестен', 'Недоступна регистрация внешней очереди.'
    try:
        if now >= _stamp(job['expires']):
            return '', ''
        if any(not cfg.get(key) or job[key] != cfg[key] for key in ('collection_name', 'catalog_path')):
            return '', ''
        data = _report(_local(job['progress']))
        started, updated = _stamp(job['started']), _stamp(data['time'])
        if _stamp(data['started']) != started or not started <= updated <= now:
            raise ValueError('Report does not belong to this window')
        state = data['state']
        finished = state in ('finished', 'stopped', 'failed')
        if not finished and (now - updated).total_seconds() > 180:
            chip = 'Нет свежего отчёта'
        else:
            chip = {
                'starting': 'Подготовка', 'waiting': 'Ожидание', 'cache': 'Перенос кэша',
                'working': 'Подготовка текста' if data.get('kind') == 'precache' else 'Обработка',
                'finished': 'Окно завершено', 'stopped': 'Остановлена', 'failed': 'Ошибка',
            }.get(state, 'Статус неизвестен')
        parts = [f"Внешняя очередь · отчёт {updated:%d.%m %H:%M}: {chip.lower()}"]
        if data.get('reason') == 'ram' and state == 'waiting':
            parts.append('недостаточно памяти')
        totals = data['totals']
        if 'completed' in totals:
            parts.append(f"завершено запусков: {int(totals['completed'])}, ошибок файлов: {int(totals['errors'])}")
        if data.get('quickComplete') is True:
            try:
                quick = _quick_result(_local(job['telemetry']), cfg, started, updated)
            except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
                quick = ''
            parts.append(quick or 'быстрый проход не подтверждён')
        return ('' if finished else 'Внешняя очередь: ' + chip.lower()), ' · '.join(parts)
    except (OSError, KeyError, ValueError, TypeError, OverflowError):
        return 'Статус неизвестен', 'Нет достоверного отчёта внешней очереди.'
