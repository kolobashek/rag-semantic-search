from __future__ import annotations

import logging
import math
import mimetypes
import shutil
import sqlite3
import tempfile
import time
import zipfile
from datetime import datetime, timezone
from functools import cache
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Optional

logger = logging.getLogger(__name__)

from ..distributions import DISTRIBUTION_UPLOAD_BYTES, DISTRIBUTIONS_ROOT, is_distribution_path
from ..embedding_collections import resolve_collection_name_from_config
from ..sqlite_runtime import cached_database
from .content_integrity import check_incoming
from .models import CloudDriveImportSource, CloudDriveJob, CloudDriveStats, CloudDriveStorageHealth, reindex_payload
from .registry import CloudDriveRegistryDB
from .shared_folders import SharedFolders, shared_write
from .storage import StorageAdapter, compute_file_checksum, guess_mime_type, resolve_storage_adapter

_METADATA_ONLY_MESSAGE = f'В папке «{DISTRIBUTIONS_ROOT}» доступен только поиск по имени и метаданным.'

INDEXABLE_EXTENSIONS = {
    ".doc",
    ".docx",
    ".xlsx",
    ".xls",
    ".pdf",
    ".pptx",
    ".rtf",
    ".txt",
    ".csv",
    ".zip",
    ".jpg",
    ".jpeg",
    ".png",
    ".gif",
    ".tif",
    ".tiff",
    ".bmp",
    ".webp",
}


class CloudDriveJobCancelled(RuntimeError):
    pass


class CloudDriveService:
    def __init__(self, *, registry: CloudDriveRegistryDB, storage: StorageAdapter, shared_folders: Optional[list[dict]] = None) -> None:
        self.registry = registry
        self.storage = storage
        self.shared_folders = SharedFolders(registry, shared_folders) if shared_folders else None

    @classmethod
    def from_config(cls, config: Dict[str, object]) -> 'CloudDriveService':
        db_path = str(config.get('cloud_drive_db_path') or '').strip()
        if not db_path:
            raise RuntimeError('Не задан cloud_drive_db_path.')
        return cls(
            registry=cached_database(CloudDriveRegistryDB, db_path),
            storage=resolve_storage_adapter(config),
            shared_folders=config.get('cloud_drive_shared_folders') or None,
        )

    def create_bootstrap_job(self, *, catalog_root: str, max_files: Optional[int] = None, import_files: bool = False) -> CloudDriveJob:
        return self.registry.queue_job(
            job_type='bootstrap',
            status='pending',
            payload={
                'catalog_root': str(catalog_root),
                'max_files': max_files,
                'import_files': bool(import_files),
                'progress': {
                    'status': 'pending',
                    'catalog': str(catalog_root),
                    'import_files': bool(import_files),
                    'limit_value': int(max_files or 0),
                    'total_files': 0,
                    'imported_files': 0,
                    'imported_folders': 0,
                    'current_path': '',
                },
            },
        )

    def get_latest_bootstrap_job(self) -> Optional[CloudDriveJob]:
        return self.registry.get_latest_job(job_type='bootstrap')

    def list_bootstrap_jobs(self, *, limit: int = 20) -> list[CloudDriveJob]:
        return self.registry.list_jobs(job_type='bootstrap', limit=limit)

    def get_job(self, job_id: str) -> Optional[CloudDriveJob]:
        return self.registry.get_job(job_id)

    def get_latest_job(self, *, job_type: str) -> Optional[CloudDriveJob]:
        return self.registry.get_latest_job(job_type=job_type)

    def list_jobs(self, *, job_type: str = '', limit: int = 20) -> list[CloudDriveJob]:
        return self.registry.list_jobs(job_type=(job_type or None), limit=limit)

    def recover_stale_jobs(
        self,
        *,
        job_types: Optional[list[str]] = None,
        lease_timeout_seconds: int = 3600,
        limit: int = 100,
    ) -> int:
        return self.registry.recover_stale_jobs(
            job_types=job_types,
            lease_timeout_seconds=lease_timeout_seconds,
            limit=limit,
        )

    def grant_permission(
        self,
        *,
        subject_type: str,
        subject_id: str,
        resource_type: str,
        resource_id: str,
        access_level: str = "viewer",
    ) -> Dict[str, str]:
        return self.registry.grant_permission(
            subject_type=subject_type,
            subject_id=subject_id,
            resource_type=resource_type,
            resource_id=resource_id,
            access_level=access_level,
        )

    def grant_path_permission(
        self,
        *,
        subject_type: str,
        subject_id: str,
        path: str,
        access_level: str = "viewer",
    ) -> Dict[str, str]:
        clean_path = str(path or "").strip().replace("\\", "/").strip("/")
        node = self.registry.get_node_by_path(clean_path)
        if node is not None:
            resource_type = "folder" if hasattr(node, "is_root") else "file"
            resource_id = str(node.id)
        else:
            resource_type = "path"
            resource_id = clean_path or "*"
        return self.grant_permission(
            subject_type=subject_type,
            subject_id=subject_id,
            resource_type=resource_type,
            resource_id=resource_id,
            access_level=access_level,
        )

    def ensure_user_home_folder(self, *, username: str) -> dict:
        folder = self.registry.ensure_user_home_folder(username=username)
        return {
            'node_type': 'folder',
            'id': folder.id,
            'name': folder.name,
            'path': folder.path,
            'source_path': folder.source_path,
            'depth': folder.depth,
            'is_root': folder.is_root,
            'created_at': folder.created_at,
            'updated_at': folder.updated_at,
        }

    def create_share_link(self, *, path: str, created_by: str = '', expires_at: str = '') -> Dict[str, str]:
        return self.registry.create_share_link(path=path, created_by=created_by, expires_at=expires_at)

    def list_share_links(self, *, path: str = '', include_inactive: bool = False) -> list[dict[str, str]]:
        return self.registry.list_share_links(path=path, include_inactive=include_inactive)

    def revoke_share_link(self, token: str) -> bool:
        return self.registry.revoke_share_link(token)

    @staticmethod
    def _import_source_to_dict(source: CloudDriveImportSource) -> dict:
        return {
            'id': source.id,
            'name': source.name,
            'source_path': source.source_path,
            'target_path': source.target_path,
            'import_files': source.import_files,
            'enabled': source.enabled,
            'created_by': source.created_by,
            'last_job_id': source.last_job_id,
            'last_status': source.last_status,
            'last_error': source.last_error,
            'last_scan_at': source.last_scan_at,
            'stats': dict(source.stats or {}),
            'created_at': source.created_at,
            'updated_at': source.updated_at,
        }

    def upsert_import_source(
        self,
        *,
        name: str,
        source_path: str,
        target_path: str = '',
        import_files: bool = True,
        enabled: bool = True,
        created_by: str = '',
    ) -> dict:
        source = self.registry.upsert_import_source(
            name=name,
            source_path=source_path,
            target_path=target_path,
            import_files=import_files,
            enabled=enabled,
            created_by=created_by,
        )
        return self._import_source_to_dict(source)

    def list_import_sources(self, *, enabled_only: bool = False, limit: int = 200) -> list[dict]:
        return [
            self._import_source_to_dict(source)
            for source in self.registry.list_import_sources(enabled_only=enabled_only, limit=limit)
        ]

    def set_import_source_enabled(self, source_id: str, enabled: bool) -> dict:
        return self._import_source_to_dict(self.registry.set_import_source_enabled(source_id, enabled))

    def create_import_job(self, *, source_id: str, max_files: Optional[int] = None) -> CloudDriveJob:
        source = self.registry.get_import_source(source_id)
        if source is None:
            raise RuntimeError(f'Import source не найден: {source_id}')
        if not source.enabled:
            raise RuntimeError(f'Import source отключён: {source.name}')
        job = self.registry.queue_job(
            job_type='import',
            status='pending',
            payload={
                'source_id': source.id,
                'source_path': source.source_path,
                'target_path': source.target_path,
                'import_files': source.import_files,
                'max_files': max_files,
                'progress': {
                    'status': 'pending',
                    'source_id': source.id,
                    'source_name': source.name,
                    'source_path': source.source_path,
                    'target_path': source.target_path,
                    'import_files': source.import_files,
                    'limit_value': int(max_files or 0),
                    'imported_files': 0,
                    'imported_folders': 0,
                    'skipped_files': 0,
                    'current_path': '',
                },
            },
        )
        self.registry.update_import_source_run(source.id, job_id=job.id, status='pending', error='')
        return job

    def run_import_job(self, job_id: str) -> dict:
        job = self.registry.get_job(job_id)
        if job is None:
            raise RuntimeError(f'Job не найден: {job_id}')
        if job.job_type != 'import':
            raise RuntimeError(f'run_import_job поддерживает только import jobs: {job.job_type}')
        payload = dict(job.payload or {})
        source_id = str(payload.get('source_id') or '').strip()
        source = self.registry.get_import_source(source_id)
        if source is None:
            raise RuntimeError(f'Import source не найден: {source_id}')
        if not source.enabled:
            raise RuntimeError(f'Import source отключён: {source.name}')
        max_files_raw = payload.get('max_files')
        max_files = int(max_files_raw) if max_files_raw not in (None, '') else None
        progress = dict(job.progress or {})
        progress.update(
            {
                'status': 'running',
                'started_at': datetime.now(timezone.utc).isoformat(),
            }
        )
        self.registry.update_job(job.id, status='running', payload={'progress': progress})
        self.registry.update_import_source_run(source.id, job_id=job.id, status='running', error='')

        def on_progress(progress_payload: Dict[str, object]) -> None:
            current_job = self.registry.get_job(job.id)
            current_progress = dict(current_job.progress if current_job else {})
            current_progress.update(progress_payload)
            current_progress['status'] = 'running'
            self.registry.update_job(job.id, status='running', payload={'progress': current_progress})

        try:
            result = self.import_from_folder(
                source_path=source.source_path,
                target_path=source.target_path,
                import_files=source.import_files,
                max_files=max_files,
                progress_callback=on_progress,
            )
            completed_progress = dict(self.registry.get_job(job.id).progress if self.registry.get_job(job.id) else {})
            completed_progress.update(
                {
                    'status': 'done',
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                    **result,
                }
            )
            self.registry.update_job(job.id, status='completed', payload={'progress': completed_progress})
            self.registry.update_import_source_run(
                source.id,
                job_id=job.id,
                status='completed',
                error='',
                stats=result,
                scanned=True,
            )
            return result
        except Exception as exc:
            failed_progress = dict(self.registry.get_job(job.id).progress if self.registry.get_job(job.id) else {})
            failed_progress.update(
                {
                    'status': 'failed',
                    'error': str(exc),
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                }
            )
            self.registry.update_job(job.id, status='failed', payload={'progress': failed_progress}, last_error=str(exc))
            self.registry.update_import_source_run(source.id, job_id=job.id, status='failed', error=str(exc))
            raise

    def run_pending_import_jobs(self, *, limit: int = 5) -> list[CloudDriveJob]:
        completed: list[CloudDriveJob] = []
        for _ in range(max(1, int(limit or 1))):
            job = self.registry.claim_pending_job(
                job_types=['import'],
                worker_id='cloud-import-worker',
                lease_seconds=900,
            )
            if job is None:
                break
            try:
                self.run_import_job(job.id)
            except Exception as exc:
                logger.warning("Cloud Drive import job %s failed: %s", job.id, exc)
            latest = self.registry.get_job(job.id)
            if latest is not None:
                completed.append(latest)
        return completed

    def list_permissions(self, *, path: str = '') -> list[dict]:
        return self.registry.list_permissions(path=path)

    def revoke_permission(self, permission_id: str) -> bool:
        return self.registry.revoke_permission(permission_id)

    def user_can_access(
        self,
        *,
        username: str,
        role: str = "",
        groups: Iterable[str] | None = None,
        path: str = "",
        file_id: str = "",
        required_level: str = "viewer",
    ) -> bool:
        return self.registry.user_can_access(
            username=username,
            role=role,
            groups=groups,
            path=path,
            file_id=file_id,
            required_level=required_level,
        )

    def user_access_map(
        self,
        *,
        username: str,
        role: str = "",
        groups: Iterable[str] | None = None,
        nodes: Iterable[tuple[str, str]] = (),
        required_level: str = "viewer",
    ) -> dict[tuple[str, str], bool]:
        return self.registry.user_access_map(
            username=username,
            role=role,
            groups=groups,
            nodes=nodes,
            required_level=required_level,
        )

    def get_storage_health(self) -> CloudDriveStorageHealth:
        result = dict(self.storage.healthcheck())
        return CloudDriveStorageHealth(
            backend=str(result.get('backend') or ''),
            ok=bool(result.get('ok')),
            writable=bool(result.get('writable')),
            target=str(result.get('target') or ''),
            error=str(result.get('error') or ''),
        )

    def ensure_storage_container(self) -> dict:
        ensure = getattr(self.storage, 'ensure_container', None)
        if callable(ensure):
            return dict(ensure())
        return dict(self.storage.healthcheck())

    def get_exact_storage_coverage(self) -> dict:
        """Exact coverage: compare all registry keys against all storage keys.

        For S3/MinIO uses list_objects_v2 (one paginated call, much faster than
        per-file HEAD requests). For local storage walks the directory once.
        Returns exact counts — no sampling.
        """
        db_keys = self.registry.all_storage_keys()
        storage_keys = self.storage.list_keys()
        missing = db_keys - storage_keys
        present = db_keys & storage_keys
        return {
            "registry_keys": len(db_keys),
            "storage_keys": len(storage_keys),
            "present": len(present),
            "missing": len(missing),
            "missing_examples": list(missing)[:5],
            "ok": not missing,
        }

    def get_storage_coverage(self, *, sample_limit: int = 25) -> dict:
        """Check whether registry objects are present in the configured storage backend.

        This is intentionally sample-based: S3/MinIO HEAD requests across the full
        registry can be slow and expensive, while a small recent sample is enough
        to detect the common misconfiguration after switching storage backends.
        """
        sample = self.registry.sample_storage_objects(limit=sample_limit)
        missing: list[dict] = []
        checked = 0
        for item in sample:
            storage_key = str(item.get("storage_key") or "")
            if not storage_key:
                continue
            checked += 1
            if not self.storage.exists(storage_key):
                missing.append(item)
        return {
            "checked": checked,
            "missing": len(missing),
            "sample_limit": max(1, min(int(sample_limit or 25), 500)),
            "missing_examples": missing[:5],
            "ok": checked == 0 or not missing,
            "needs_backfill": bool(missing),
        }

    def get_index_coverage(self, *, index_state_db_path: str, sample_limit: int = 25) -> dict:
        files = self.registry.list_active_file_index_records()
        sample_size = max(1, min(int(sample_limit or 25), 500))
        index_path = Path(str(index_state_db_path or "")).expanduser()
        index_available, indexed_by_file, indexed_by_path = self._load_index_coverage_state(index_path)

        missing: list[dict[str, Any]] = []
        stale: list[dict[str, Any]] = []
        errored: list[dict[str, Any]] = []
        unsupported_missing: list[dict[str, Any]] = []
        indexable_missing: list[dict[str, Any]] = []
        indexable_stale: list[dict[str, Any]] = []
        indexable_errored: list[dict[str, Any]] = []
        indexable_unavailable: list[dict[str, Any]] = []
        indexed_current = 0
        indexable_total = 0
        indexable_indexed_current = 0
        metadata_only = 0
        for file_row in files:
            if is_distribution_path(file_row['path']):
                metadata_only += 1
                continue
            is_indexable = self._is_indexable_registry_file(file_row)
            if is_indexable:
                indexable_total += 1
            reason, best, legacy_path_match = self._classify_index_coverage_file(
                file_row,
                indexed_by_file=indexed_by_file,
                indexed_by_path=indexed_by_path,
            )
            if reason == "missing":
                missing.append(file_row)
                if is_indexable:
                    if not self._is_reindex_material_available(file_row):
                        indexable_unavailable.append({**file_row, "coverage_reason": "missing"})
                        continue
                    indexable_missing.append(file_row)
                else:
                    unsupported_missing.append(file_row)
                continue
            if reason == "error":
                error_row = {**file_row, "last_error": str(best.get("last_error") or "")}
                errored.append(error_row)
                if is_indexable:
                    if not self._is_reindex_material_available(file_row):
                        indexable_unavailable.append({**error_row, "coverage_reason": "error"})
                        continue
                    indexable_errored.append(error_row)
                continue
            if reason == "stale":
                stale_row = {
                    **file_row,
                    "indexed_version_id": str(best.get("cloud_version_id") or ""),
                    "indexed_path": str(best.get("full_path") or ""),
                }
                stale.append(stale_row)
                if is_indexable:
                    if not self._is_reindex_material_available(file_row):
                        indexable_unavailable.append({**stale_row, "coverage_reason": "stale"})
                        continue
                    indexable_stale.append(stale_row)
                continue
            indexed_current += 1
            if is_indexable:
                indexable_indexed_current += 1

        total = len(files) - metadata_only
        coverage_pct = round((indexed_current / total) * 100, 2) if total else 100.0
        indexable_coverage_pct = (
            round((indexable_indexed_current / indexable_total) * 100, 2)
            if indexable_total
            else 100.0
        )
        return {
            "index_state_db_path": str(index_path),
            "index_available": index_available,
            "registry_files": len(files),
            "metadata_only": metadata_only,
            "indexed_current": indexed_current,
            "indexable_registry_files": indexable_total,
            "indexable_indexed_current": indexable_indexed_current,
            "indexable_missing": len(indexable_missing),
            "indexable_stale": len(indexable_stale),
            "indexable_errored": len(indexable_errored),
            "indexable_unavailable": len(indexable_unavailable),
            "unsupported_missing": len(unsupported_missing),
            "missing": len(missing),
            "stale": len(stale),
            "errored": len(errored),
            "coverage_pct": coverage_pct,
            "indexable_coverage_pct": indexable_coverage_pct,
            "ok": (
                index_available
                and not indexable_missing
                and not indexable_stale
                and not indexable_errored
                and not indexable_unavailable
            ),
            "sample_limit": sample_size,
            "missing_examples": missing[:sample_size],
            "indexable_missing_examples": indexable_missing[:sample_size],
            "indexable_unavailable_examples": indexable_unavailable[:sample_size],
            "unsupported_missing_examples": unsupported_missing[:sample_size],
            "stale_examples": stale[:sample_size],
            "error_examples": errored[:sample_size],
        }

    def enqueue_index_coverage_repair(
        self,
        *,
        index_state_db_path: str,
        scopes: str | list[str] = "missing,stale,error",
        limit: int = 100,
    ) -> dict[str, Any]:
        requested = {
            str(item or "").strip().lower()
            for item in (scopes.split(",") if isinstance(scopes, str) else scopes)
            if str(item or "").strip()
        }
        allowed = {"missing", "stale", "error"}
        clean_scopes = requested & allowed
        if not clean_scopes:
            raise RuntimeError(f"Не задан scope repair. Допустимо: {', '.join(sorted(allowed))}")
        clean_limit = max(1, min(int(limit or 100), 1000))
        index_path = Path(str(index_state_db_path or "")).expanduser()
        index_available, indexed_by_file, indexed_by_path = self._load_index_coverage_state(index_path)
        if not index_available:
            raise RuntimeError(f"Index state DB недоступна: {index_path}")

        candidates: list[tuple[dict[str, Any], str]] = []
        for file_row in self.registry.list_active_file_index_records():
            if not self._is_indexable_registry_file(file_row):
                continue
            reason, _best, _legacy_path_match = self._classify_index_coverage_file(
                file_row,
                indexed_by_file=indexed_by_file,
                indexed_by_path=indexed_by_path,
            )
            if reason in clean_scopes:
                candidates.append((file_row, reason))

        latest_jobs: dict[str, CloudDriveJob] = {}
        candidate_ids = [str(row.get("id") or "") for row, _reason in candidates]
        for offset in range(0, len(candidate_ids), 500):
            latest_jobs.update(
                self.registry.list_latest_jobs_for_files(
                    candidate_ids[offset:offset + 500],
                    job_types=["reindex"],
                )
            )
        queued: list[dict[str, str]] = []
        skipped_existing = 0
        skipped_missing_file = 0
        skipped_unavailable = 0
        for file_row, reason in candidates:
            if len(queued) >= clean_limit:
                break
            if not self._is_reindex_material_available(file_row):
                skipped_unavailable += 1
                continue
            file_id = str(file_row.get("id") or "")
            latest = latest_jobs.get(file_id)
            if latest is not None and latest.status in {"pending", "running"}:
                skipped_existing += 1
                continue
            registry_file = self.registry.get_file_by_id(file_id)
            if registry_file is None:
                skipped_missing_file += 1
                continue
            job = self._queue_reindex_file(registry_file, reason=f"coverage_{reason}")
            if job is not None:
                queued.append({"job_id": job.id, "file_id": file_id, "path": registry_file.path, "reason": reason})

        return {
            "ok": True,
            "index_state_db_path": str(index_path),
            "scopes": sorted(clean_scopes),
            "limit": clean_limit,
            "candidates": len(candidates),
            "queued": len(queued),
            "skipped_existing": skipped_existing,
            "skipped_missing_file": skipped_missing_file,
            "skipped_unavailable": skipped_unavailable,
            "jobs": queued,
        }

    def quarantine_unavailable_index_coverage(
        self,
        *,
        index_state_db_path: str,
        limit: int = 100,
        dry_run: bool = True,
    ) -> dict[str, Any]:
        clean_limit = max(1, min(int(limit or 100), 1000))
        index_path = Path(str(index_state_db_path or "")).expanduser()
        index_available, indexed_by_file, indexed_by_path = self._load_index_coverage_state(index_path)
        if not index_available:
            raise RuntimeError(f"Index state DB недоступна: {index_path}")

        candidates: list[tuple[dict[str, Any], str]] = []
        for file_row in self.registry.list_active_file_index_records():
            if len(candidates) >= clean_limit:
                break
            if not self._is_indexable_registry_file(file_row):
                continue
            reason, _best, _legacy_path_match = self._classify_index_coverage_file(
                file_row,
                indexed_by_file=indexed_by_file,
                indexed_by_path=indexed_by_path,
            )
            if reason not in {"missing", "stale", "error"}:
                continue
            if self._is_reindex_material_available(file_row):
                continue
            candidates.append((file_row, reason))

        quarantined: list[dict[str, str]] = []
        if not dry_run:
            for file_row, reason in candidates:
                registry_file = self.registry.get_file_by_id(str(file_row.get("id") or ""))
                if registry_file is None or registry_file.deleted_at or is_distribution_path(registry_file.path):
                    continue
                self._queue_cleanup_file(
                    registry_file,
                    reason=f"coverage_unavailable_{reason}",
                    path=registry_file.path,
                )
                deleted = self.registry.delete_file(registry_file.path)
                quarantined.append(
                    {
                        "id": deleted.id,
                        "path": deleted.path,
                        "reason": reason,
                        "deleted_at": deleted.deleted_at,
                    }
                )

        return {
            "ok": True,
            "dry_run": bool(dry_run),
            "index_state_db_path": str(index_path),
            "limit": clean_limit,
            "candidates": len(candidates),
            "quarantined": len(quarantined),
            "items": quarantined if not dry_run else [
                {
                    "id": str(row.get("id") or ""),
                    "path": str(row.get("path") or ""),
                    "reason": reason,
                }
                for row, reason in candidates
            ],
        }

    @staticmethod
    def _classify_index_coverage_file(
        file_row: dict[str, Any],
        *,
        indexed_by_file: dict[str, list[dict[str, Any]]],
        indexed_by_path: dict[str, dict[str, Any]],
    ) -> tuple[str, dict[str, Any], bool]:
        file_id = str(file_row.get("id") or "")
        current_version = str(file_row.get("current_version_id") or "")
        rows = indexed_by_file.get(file_id) or []
        current_rows = [
            row for row in rows
            if str(row.get("cloud_version_id") or "") == current_version
        ]
        best = current_rows[0] if current_rows else (rows[0] if rows else None)
        legacy_path_match = False
        if best is None:
            source_key = CloudDriveService._index_coverage_path_key(str(file_row.get("source_path") or ""))
            best = indexed_by_path.get(source_key) if source_key else None
            legacy_path_match = best is not None
        if best is None:
            return "missing", {}, False
        if str(best.get("status") or "") == "error":
            return "error", best, legacy_path_match
        if not current_rows and not legacy_path_match:
            return "stale", best, legacy_path_match
        return "current", best, legacy_path_match

    @staticmethod
    def _load_index_coverage_state(index_path: Path) -> tuple[bool, dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
        indexed_by_file: dict[str, list[dict[str, Any]]] = {}
        indexed_by_path: dict[str, dict[str, Any]] = {}
        index_available = index_path.is_file()
        if index_available:
            try:
                with sqlite3.connect(str(index_path)) as conn:
                    conn.row_factory = sqlite3.Row
                    rows = conn.execute(
                        """
                        SELECT full_path, cloud_file_id, cloud_version_id, cloud_path,
                               indexed_stage, status, last_error, updated_at
                        FROM state_entries
                        """
                    ).fetchall()
                for row in rows:
                    row_dict = dict(row)
                    full_path_key = CloudDriveService._index_coverage_path_key(str(row["full_path"] or ""))
                    if full_path_key and full_path_key not in indexed_by_path:
                        indexed_by_path[full_path_key] = row_dict
                    file_id = str(row["cloud_file_id"] or "")
                    if not file_id:
                        continue
                    indexed_by_file.setdefault(file_id, []).append(row_dict)
            except sqlite3.Error:
                index_available = False
        return index_available, indexed_by_file, indexed_by_path

    @staticmethod
    def _is_indexable_registry_file(file_row: dict[str, Any]) -> bool:
        path = Path(str(file_row.get("path") or file_row.get("name") or ""))
        if path.name.startswith("~$") or is_distribution_path(str(path)):
            return False
        ext = path.suffix.lower()
        return ext in INDEXABLE_EXTENSIONS

    @staticmethod
    def _index_coverage_path_key(path: str) -> str:
        clean = str(path or "").strip().replace("\\", "/")
        while "//" in clean:
            clean = clean.replace("//", "/")
        return clean.lower()

    def _is_reindex_material_available(self, file_row: dict[str, Any]) -> bool:
        source_path_text = str(file_row.get("source_path") or "").strip()
        if source_path_text:
            source_path = Path(source_path_text)
            if source_path.exists() and source_path.is_file():
                return True
        storage_key = str(file_row.get("storage_key") or "").strip()
        if not storage_key:
            return False
        try:
            return bool(self.storage.exists(storage_key))
        except Exception:
            return False

    @staticmethod
    def _immutable_storage_key(*, checksum: str, filename: str) -> str:
        clean_checksum = str(checksum or '').strip().lower()
        if not clean_checksum:
            raise RuntimeError('Не удалось вычислить checksum файла.')
        suffix = Path(str(filename or '')).suffix.lower()
        return f'objects/sha256/{clean_checksum[:2]}/{clean_checksum[2:4]}/{clean_checksum}{suffix}'

    def get_node(self, path: str = '') -> dict:
        clean_path = str(path or '').strip().replace('\\', '/').strip('/')
        if not clean_path:
            folder = self.registry.get_root_folder()
            if folder is None:
                raise RuntimeError('Cloud Drive registry ещё не инициализирован.')
            return {
                'node_type': 'folder',
                'id': folder.id,
                'name': folder.name,
                'path': folder.path,
                'source_path': folder.source_path,
                'depth': folder.depth,
                'is_root': folder.is_root,
                'created_at': folder.created_at,
                'updated_at': folder.updated_at,
            }
        node = self.registry.get_node_by_path(clean_path)
        if node is None:
            raise RuntimeError(f'Узел не найден: {clean_path}')
        if hasattr(node, 'folder_id'):
            return {
                'node_type': 'file',
                'id': node.id,
                'folder_id': node.folder_id,
                'name': node.name,
                'path': node.path,
                'storage_key': node.storage_key,
                'mime_type': node.mime_type,
                'size_bytes': node.size_bytes,
                'checksum': node.checksum,
                'source_path': node.source_path,
                'current_version_id': node.current_version_id,
                'created_at': node.created_at,
                'updated_at': node.updated_at,
                'deleted_at': node.deleted_at,
            }
        return {
            'node_type': 'folder',
            'id': node.id,
            'name': node.name,
            'path': node.path,
            'source_path': node.source_path,
            'depth': node.depth,
            'is_root': node.is_root,
            'created_at': node.created_at,
            'updated_at': node.updated_at,
        }

    def list_directory(self, path: str = '') -> dict:
        folder_data = self.get_node(path)
        if folder_data['node_type'] != 'folder':
            raise RuntimeError(f'Путь не является каталогом: {path}')
        folder = self.registry.get_root_folder() if not folder_data['path'] else self.registry.get_folder_by_path(folder_data['path'])
        if folder is None:
            raise RuntimeError(f'Каталог не найден: {path}')
        folders = self.registry.list_child_folders(folder.id)
        files = self.registry.list_files_in_folder(folder.id)
        return {
            'folder': folder_data,
            'folders': [
                {
                    'node_type': 'folder',
                    'id': item.id,
                    'name': item.name,
                    'path': item.path,
                    'source_path': item.source_path,
                    'depth': item.depth,
                    'is_root': item.is_root,
                    'created_at': item.created_at,
                    'updated_at': item.updated_at,
                }
                for item in folders
            ],
            'files': [
                {
                    'node_type': 'file',
                    'id': item.id,
                    'folder_id': item.folder_id,
                    'name': item.name,
                    'path': item.path,
                    'storage_key': item.storage_key,
                    'mime_type': item.mime_type,
                    'size_bytes': item.size_bytes,
                    'checksum': item.checksum,
                    'source_path': item.source_path,
                    'current_version_id': item.current_version_id,
                    'created_at': item.created_at,
                    'updated_at': item.updated_at,
                    'deleted_at': item.deleted_at,
                }
                for item in files
            ],
        }

    def search_nodes(
        self,
        *,
        query: str,
        path: str = '',
        limit: int = 50,
        offset: int = 0,
        node_type: str = '',
        extension: str = '',
        mime_type: str = '',
    ) -> dict:
        clean_query = str(query or '').strip()
        if not clean_query:
            return {
                'query': '',
                'path': str(path or ''),
                'items': [],
                'count': 0,
                'total': 0,
                'limit': max(1, min(int(limit or 50), 500)),
                'offset': max(0, int(offset or 0)),
                'next_offset': None,
            }
        clean_path = str(path or '').strip().replace('\\', '/').strip('/')
        if clean_path and self.registry.get_folder_by_path(clean_path) is None:
            raise RuntimeError(f'Каталог не найден: {path}')
        return self.registry.search_nodes_page(
            query=clean_query,
            path=clean_path,
            limit=limit,
            offset=offset,
            node_type=node_type,
            extension=extension,
            mime_type=mime_type,
        )

    def list_changes(self, *, since: str = '', limit: int = 500) -> dict:
        changes = self.registry.list_changes(since=since, limit=limit)
        next_cursor = self.registry.change_cursor(changes[-1]) if changes else str(since or '')
        return {
            'since': str(since or ''),
            'next_cursor': next_cursor,
            'changes': changes,
        }

    def register_sync_client(
        self,
        *,
        username: str,
        device_id: str,
        display_name: str = '',
        platform: str = '',
        status: str = 'online',
        metadata: Optional[Dict[str, Any]] = None,
    ) -> dict:
        return self._sync_client_to_dict(
            self.registry.register_sync_client(
                username=username,
                device_id=device_id,
                display_name=display_name,
                platform=platform,
                status=status,
                metadata=metadata or {},
            )
        )

    def list_sync_clients(self, *, username: str = '', include_offline: bool = True, limit: int = 100) -> list[dict]:
        return [
            self._sync_client_to_dict(client)
            for client in self.registry.list_sync_clients(
                username=username,
                include_offline=include_offline,
                limit=limit,
            )
        ]

    def upsert_sync_pair(
        self,
        *,
        client_id: str,
        local_path: str,
        cloud_path: str = '',
        conflict_policy: str = 'ask',
        enabled: bool = True,
    ) -> dict:
        return self._sync_pair_to_dict(
            self.registry.upsert_sync_pair(
                client_id=client_id,
                local_path=local_path,
                cloud_path=cloud_path,
                conflict_policy=conflict_policy,
                enabled=enabled,
            )
        )

    def list_sync_pairs(self, *, username: str = '', client_id: str = '', enabled_only: bool = False) -> list[dict]:
        return [
            self._sync_pair_to_dict(pair)
            for pair in self.registry.list_sync_pairs(
                username=username,
                client_id=client_id,
                enabled_only=enabled_only,
            )
        ]

    def delete_sync_pair(self, pair_id: str, *, client_id: str = '') -> dict:
        return {'ok': self.registry.delete_sync_pair(pair_id, client_id=client_id)}

    def set_selective_sync_paths(
        self,
        *,
        client_id: str,
        paths: list[str],
        mode: str = 'exclude',
        replace: bool = True,
    ) -> dict:
        items = self.registry.set_selective_sync_paths(
            client_id=client_id,
            paths=paths,
            mode=mode,
            replace=replace,
        )
        return {'client_id': str(client_id), 'mode': str(mode or 'exclude'), 'paths': items, 'count': len(items)}

    def list_selective_sync_paths(self, *, username: str = '', client_id: str = '') -> dict:
        items = self.registry.list_selective_sync_paths(username=username, client_id=client_id)
        return {'client_id': str(client_id or ''), 'paths': items, 'count': len(items)}

    def record_sync_conflict(
        self,
        *,
        client_id: str,
        path: str,
        conflict_type: str,
        pair_id: str = '',
        local_path: str = '',
        cloud_path: str = '',
        local_version: str = '',
        cloud_version: str = '',
        details: Optional[Dict[str, Any]] = None,
    ) -> dict:
        return self._sync_conflict_to_dict(
            self.registry.record_sync_conflict(
                client_id=client_id,
                pair_id=pair_id,
                path=path,
                local_path=local_path,
                cloud_path=cloud_path,
                conflict_type=conflict_type,
                local_version=local_version,
                cloud_version=cloud_version,
                details=details or {},
            )
        )

    def list_sync_conflicts(
        self,
        *,
        username: str = '',
        client_id: str = '',
        status: str = 'open',
        limit: int = 100,
    ) -> list[dict]:
        return [
            self._sync_conflict_to_dict(conflict)
            for conflict in self.registry.list_sync_conflicts(
                username=username,
                client_id=client_id,
                status=status,
                limit=limit,
            )
        ]

    def resolve_sync_conflict(self, conflict_id: str, *, resolution: str, resolved_by: str = '') -> dict:
        return self._sync_conflict_to_dict(
            self.registry.resolve_sync_conflict(
                conflict_id,
                resolution=resolution,
                resolved_by=resolved_by,
            )
        )

    @shared_write
    def create_folder(self, *, parent_path: str = '', name: str, created_by: str = '') -> dict:
        folder = self.registry.create_folder(parent_path=parent_path, name=name, created_by=created_by)
        return {
            'node_type': 'folder',
            'id': folder.id,
            'name': folder.name,
            'path': folder.path,
            'source_path': folder.source_path,
            'depth': folder.depth,
            'is_root': folder.is_root,
            'created_at': folder.created_at,
            'updated_at': folder.updated_at,
        }

    @staticmethod
    def _blank_docx_bytes() -> bytes:
        import io

        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(
                "[Content_Types].xml",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
</Types>""",
            )
            archive.writestr(
                "_rels/.rels",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>
</Relationships>""",
            )
            archive.writestr(
                "word/document.xml",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
  <w:body><w:p/><w:sectPr/></w:body>
</w:document>""",
            )
        return buffer.getvalue()

    @staticmethod
    def _blank_xlsx_bytes() -> bytes:
        import io

        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(
                "[Content_Types].xml",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
</Types>""",
            )
            archive.writestr(
                "_rels/.rels",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>""",
            )
            archive.writestr(
                "xl/_rels/workbook.xml.rels",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>""",
            )
            archive.writestr(
                "xl/workbook.xml",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Лист1" sheetId="1" r:id="rId1"/></sheets>
</workbook>""",
            )
            archive.writestr(
                "xl/worksheets/sheet1.xml",
                """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData/>
</worksheet>""",
            )
        return buffer.getvalue()

    def create_blank_file(self, *, parent_path: str = '', filename: str, file_type: str) -> dict:
        templates: dict[str, tuple[str, str, bytes]] = {
            "word": (
                ".docx",
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                self._blank_docx_bytes(),
            ),
            "excel": (
                ".xlsx",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                self._blank_xlsx_bytes(),
            ),
            "text": (".txt", "text/plain", b""),
        }
        clean_type = str(file_type or "").strip().lower()
        if clean_type not in templates:
            raise RuntimeError(f"Неизвестный тип файла: {file_type}")
        suffix, mime_type, content = templates[clean_type]
        clean_name = str(filename or "").strip().strip("/\\")
        if not clean_name:
            raise RuntimeError("Не задано имя файла.")
        if not clean_name.lower().endswith(suffix):
            clean_name = f"{clean_name}{suffix}"
        clean_parent = str(parent_path or "").strip().replace("\\", "/").strip("/")
        target_path = f"{clean_parent}/{clean_name}" if clean_parent else clean_name
        if self.registry.get_node_by_path(target_path) is not None:
            raise RuntimeError(f"Файл или папка уже существует: {target_path}")

        tmp_path = ""
        try:
            with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
                tmp.write(content)
                tmp_path = tmp.name
            return self.upload_file(
                parent_path=clean_parent,
                filename=clean_name,
                source_path=tmp_path,
                mime_type=mime_type,
            )
        finally:
            if tmp_path:
                Path(tmp_path).unlink(missing_ok=True)

    @staticmethod
    def _sync_client_to_dict(client: Any) -> dict:
        return {
            'id': client.id,
            'username': client.username,
            'device_id': client.device_id,
            'display_name': client.display_name,
            'platform': client.platform,
            'status': client.status,
            'last_seen_at': client.last_seen_at,
            'metadata': dict(client.metadata or {}),
            'created_at': client.created_at,
            'updated_at': client.updated_at,
        }

    @staticmethod
    def _sync_pair_to_dict(pair: Any) -> dict:
        return {
            'id': pair.id,
            'client_id': pair.client_id,
            'username': pair.username,
            'local_path': pair.local_path,
            'cloud_path': pair.cloud_path,
            'conflict_policy': pair.conflict_policy,
            'enabled': bool(pair.enabled),
            'created_at': pair.created_at,
            'updated_at': pair.updated_at,
        }

    @staticmethod
    def _sync_conflict_to_dict(conflict: Any) -> dict:
        return {
            'id': conflict.id,
            'client_id': conflict.client_id,
            'pair_id': conflict.pair_id,
            'username': conflict.username,
            'path': conflict.path,
            'local_path': conflict.local_path,
            'cloud_path': conflict.cloud_path,
            'conflict_type': conflict.conflict_type,
            'local_version': conflict.local_version,
            'cloud_version': conflict.cloud_version,
            'status': conflict.status,
            'resolution': conflict.resolution,
            'details': dict(conflict.details or {}),
            'resolved_by': conflict.resolved_by,
            'resolved_at': conflict.resolved_at,
            'created_at': conflict.created_at,
            'updated_at': conflict.updated_at,
        }

    def get_download_descriptor(self, path: str) -> dict:
        node = self.registry.get_file_by_path(str(path or '').strip().replace('\\', '/').strip('/'))
        if node is None or node.deleted_at:
            raise RuntimeError(f'Файл не найден: {path}')
        if callable(getattr(self.storage, 'open_download', None)):
            return {
                'mode': 'storage_stream',
                'filename': node.name,
                'mime_type': node.mime_type or mimetypes.guess_type(node.name)[0] or 'application/octet-stream',
                'size_bytes': node.size_bytes,
                'storage_key': node.storage_key,
                'checksum': node.checksum,
                'path': node.path,
            }
        presign = getattr(self.storage, 'presigned_download_url', None)
        if callable(presign):
            if not self.storage.exists(node.storage_key):
                raise RuntimeError(f'Файл отсутствует в storage backend: {node.storage_key}')
            return {
                'mode': 'redirect_url',
                'url': str(presign(node.storage_key, expires_in=3600)),
                'filename': node.name,
                'mime_type': node.mime_type or mimetypes.guess_type(node.name)[0] or 'application/octet-stream',
                'size_bytes': node.size_bytes,
                'storage_key': node.storage_key,
                'path': node.path,
            }
        storage_path = Path(self.storage.resolve_path(node.storage_key))
        if not storage_path.exists() or not storage_path.is_file():
            raise RuntimeError(f'Файл отсутствует в storage backend: {node.storage_key}')
        mime_type = node.mime_type or mimetypes.guess_type(node.name)[0] or 'application/octet-stream'
        return {
            'mode': 'local_file',
            'file_path': str(storage_path),
            'filename': node.name,
            'mime_type': mime_type,
            'size_bytes': node.size_bytes,
            'storage_key': node.storage_key,
            'path': node.path,
        }

    @shared_write
    def upload_file(
        self,
        *,
        parent_path: str = '',
        filename: str,
        source_path: str,
        mime_type: str = '',
        create_id: str = '',
        created_by: str = '',
    ) -> dict:
        clean_name = str(filename or '').strip().strip('/\\')
        if not clean_name:
            raise RuntimeError('Не задано имя файла.')
        clean_parent = str(parent_path or '').strip().replace('\\', '/').strip('/')
        parent = self.registry.get_root_folder() if not clean_parent else self.registry.get_folder_by_path(clean_parent)
        if parent is None:
            raise RuntimeError(f'Родительский каталог не найден: {clean_parent or "/"}')
        source = Path(source_path)
        if not source.exists() or not source.is_file():
            raise RuntimeError(f'Временный файл не найден: {source}')
        target_path = f'{clean_parent}/{clean_name}' if clean_parent else clean_name
        distribution = is_distribution_path(parent.path)
        if distribution and source.stat().st_size > DISTRIBUTION_UPLOAD_BYTES:
            raise RuntimeError('В «Дистрибутивах» можно загружать файлы размером до 10 ГБ.')
        actual_mime = str(mime_type or '').strip() or guess_mime_type(source)
        checksum = compute_file_checksum(source)
        integrity = 'not_applicable' if distribution else check_incoming(source, clean_name, checksum)
        storage_key = self._immutable_storage_key(checksum=checksum, filename=clean_name)
        if not self.storage.exists(storage_key):
            self.storage.put_file(source, storage_key)
        file_data = dict(
            name=clean_name,
            storage_key=storage_key,
            mime_type=actual_mime,
            size_bytes=int(source.stat().st_size),
            checksum=checksum,
            source_path=str(Path(parent.source_path) / clean_name) if parent.source_path else '',
        )
        if create_id:
            file_row = self.registry.insert_import_file(
                parent_id=parent.id, parent_path=clean_parent, source_mtime=source.stat().st_mtime,
                created_by=created_by, create_id=create_id, **file_data,
            )
        else:
            file_row = self.registry.upsert_file(folder_id=parent.id, path=target_path, **file_data)
            self._queue_reindex_file(file_row, reason='upload')
        return {
            'node_type': 'file',
            'id': file_row.id,
            'folder_id': file_row.folder_id,
            'name': file_row.name,
            'path': file_row.path,
            'storage_key': file_row.storage_key,
            'mime_type': file_row.mime_type,
            'size_bytes': file_row.size_bytes,
            'checksum': file_row.checksum,
            'content_integrity': integrity,
            'source_path': file_row.source_path,
            'current_version_id': file_row.current_version_id,
            'created_at': file_row.created_at,
            'updated_at': file_row.updated_at,
            'deleted_at': file_row.deleted_at,
        }

    def list_versions(self, path: str) -> dict:
        versions = self.registry.list_file_versions(path=path)
        file_row = self.registry.get_file_by_path(path)
        if file_row is None:
            raise RuntimeError(f'Файл не найден: {path}')
        return {
            'file': {
                'id': file_row.id,
                'name': file_row.name,
                'path': file_row.path,
                'current_version_id': file_row.current_version_id,
                'size_bytes': file_row.size_bytes,
                'mime_type': file_row.mime_type,
                'updated_at': file_row.updated_at,
            },
            'versions': versions,
        }

    def import_missing_file_from_source(
        self, *, path: str, source_path: str, apply: bool = False, actor: str = 'cli',
    ) -> dict:
        """Import a missing file with stable-copy/readback checks and an insert-only commit."""
        clean_path = self.registry._normalize_path(path)
        if not clean_path or any(part == '..' or '\x00' in part for part in clean_path.split('/')):
            raise ValueError('Import requires a destination filename')
        if self.shared_folders and self.shared_folders.mount(clean_path):
            raise RuntimeError('Live shared folders must use their own synchronization worker')
        source = Path(source_path)
        before = source.stat()
        if not source.is_file():
            raise RuntimeError('Import source must be a file')
        if not math.isfinite(before.st_mtime) or not 0 < before.st_mtime <= time.time() + 300:
            raise RuntimeError('Source modification time is unknown or in the future')
        preview = {'path': clean_path, 'source_path': str(source),
                   'source_size': before.st_size, 'source_mtime': before.st_mtime, 'applied': False}
        if not apply:
            return preview
        parent_path, _, name = clean_path.rpartition('/')
        parent = self.registry.ensure_import_folder(path=parent_path, source_path=str(source.parent))
        actual_path = f'{parent.path}/{name}' if parent.path else name
        if self.shared_folders and self.shared_folders.mount(actual_path):
            raise RuntimeError('Live shared folders must use their own synchronization worker')
        if self.registry.get_file_by_path(actual_path) or self.registry.get_folder_by_path(actual_path, include_deleted=True):
            raise RuntimeError('Import target already exists or was deleted; reconcile explicitly')
        with tempfile.TemporaryDirectory(prefix='rag-import-') as temp:
            snapshot = Path(temp) / 'incoming'
            shutil.copyfile(source, snapshot)
            after = source.stat()
            if ((before.st_size, before.st_mtime_ns, before.st_ino)
                    != (after.st_size, after.st_mtime_ns, after.st_ino)
                    or snapshot.stat().st_size != before.st_size):
                raise RuntimeError('Source changed while copying; retry after editing stops')
            checksum = compute_file_checksum(snapshot)
            if not is_distribution_path(actual_path):
                check_incoming(snapshot, name, checksum)
            storage_key = self._immutable_storage_key(checksum=checksum, filename=name)
            if not self.storage.exists(storage_key):
                self.storage.put_file(snapshot, storage_key)
            verified = Path(temp) / 'verified'
            self.storage.download_file(storage_key, verified)
            if verified.stat().st_size != before.st_size or compute_file_checksum(verified) != checksum:
                raise RuntimeError('Incoming stored version failed checksum verification')
            saved = self.registry.insert_import_file(
                parent_id=parent.id, parent_path=parent.path, name=name, storage_key=storage_key,
                mime_type=guess_mime_type(source), size_bytes=before.st_size, checksum=checksum,
                source_path=str(source), source_mtime=before.st_mtime, created_by=actor,
            )
        self._queue_reindex_file(saved, reason='source-import')
        return {**preview, 'path': saved.path, 'action': 'created', 'id': saved.id,
                'current_version_id': saved.current_version_id, 'checksum': saved.checksum, 'applied': True}

    def reconcile_file_from_source(
        self, *, path: str, source_path: str, apply: bool = False, actor: str = 'cli',
    ) -> dict:
        """Reconcile one existing file, retaining both copies in immutable history."""
        current = self.registry.get_file_by_path(path)
        if current is None or current.deleted_at:
            raise RuntimeError('Reconciliation requires an existing active cloud file')
        if self.shared_folders and self.shared_folders.mount(current.path):
            raise RuntimeError('Live shared folders must use their own synchronization worker')
        source = Path(source_path)
        before = source.stat()
        if not source.is_file():
            raise RuntimeError('Reconciliation source must be a file')
        if not math.isfinite(before.st_mtime) or not 0 < before.st_mtime <= time.time() + 300:
            raise RuntimeError('Source modification time is unknown or in the future')
        preview = {'path': current.path, 'source_path': str(source),
                   'source_mtime': before.st_mtime, 'cloud_source_mtime': current.source_mtime,
                   'source_size': before.st_size, 'cloud_size': current.size_bytes,
                   'current_version_id': current.current_version_id, 'applied': False}
        if not apply:
            return preview
        # Verify the old bytes before replacing anything. A registry row alone
        # does not prove that a usable historical version exists in storage.
        if (not current.checksum or not current.storage_key.startswith('objects/sha256/')
                or Path(current.storage_key).stem != current.checksum):
            raise RuntimeError('Current copy is not immutable; preserve it before reconciliation')
        with tempfile.TemporaryDirectory(prefix='rag-reconcile-') as temp:
            temp_root = Path(temp)
            old_copy = temp_root / 'previous'
            self.storage.download_file(current.storage_key, old_copy)
            if (old_copy.stat().st_size != current.size_bytes
                    or compute_file_checksum(old_copy) != current.checksum):
                raise RuntimeError('Current stored version is damaged; reconciliation aborted')
            snapshot = temp_root / 'incoming'
            shutil.copyfile(source, snapshot)
            after = source.stat()
            if ((before.st_size, before.st_mtime_ns, before.st_ino)
                    != (after.st_size, after.st_mtime_ns, after.st_ino)
                    or snapshot.stat().st_size != before.st_size):
                raise RuntimeError('Source changed while copying; retry after editing stops')
            checksum = compute_file_checksum(snapshot)
            if (
                checksum != current.checksum and before.st_mtime > current.source_mtime
                and not is_distribution_path(current.path)
            ):
                check_incoming(snapshot, current.name, checksum)
            storage_key = self._immutable_storage_key(checksum=checksum, filename=current.name)
            if not self.storage.exists(storage_key):
                self.storage.put_file(snapshot, storage_key)
            verified = temp_root / 'verified'
            self.storage.download_file(storage_key, verified)
            if (verified.stat().st_size != before.st_size
                    or compute_file_checksum(verified) != checksum):
                raise RuntimeError('Incoming stored version failed checksum verification')
            result = self.registry.reconcile_file_version(
                path=current.path, expected_version_id=current.current_version_id,
                expected_updated_at=current.updated_at, storage_key=storage_key,
                checksum=checksum, size_bytes=before.st_size, source_path=str(source),
                source_mtime=before.st_mtime, created_by=actor,
            )
        if result['action'] == 'updated':
            refreshed = self.registry.get_file_by_path(current.path)
            if refreshed is not None:
                self._queue_reindex_file(refreshed, reason='source-reconcile')
        return {**preview, **result, 'applied': True}

    @shared_write
    def move_node(self, *, source_path: str, dest_parent_path: str = '', new_name: str = '') -> dict:
        source_node = self.registry.get_node_by_path(source_path)
        if source_node is None:
            raise RuntimeError(f'Узел не найден: {source_path}')
        if hasattr(source_node, 'folder_id'):
            file_row = self.registry.rename_move_file(
                source_path=source_path,
                dest_parent_path=dest_parent_path,
                new_name=new_name,
            )
            if file_row.path != source_node.path:
                reason = 'move_to_distributions' if is_distribution_path(file_row.path) else 'move'
                self._queue_cleanup_file(source_node, reason=reason, path=source_node.path)
            self._queue_reindex_file(file_row, reason='move')
            return {
                'node_type': 'file',
                'id': file_row.id,
                'folder_id': file_row.folder_id,
                'name': file_row.name,
                'path': file_row.path,
                'storage_key': file_row.storage_key,
                'mime_type': file_row.mime_type,
                'size_bytes': file_row.size_bytes,
                'checksum': file_row.checksum,
                'source_path': file_row.source_path,
                'current_version_id': file_row.current_version_id,
                'created_at': file_row.created_at,
                'updated_at': file_row.updated_at,
                'deleted_at': file_row.deleted_at,
            }
        old_prefix = source_node.path
        target_name = str(new_name or source_node.name).strip()
        clean_parent = str(dest_parent_path or '').strip().replace('\\', '/').strip('/')
        new_prefix = f'{clean_parent}/{target_name}' if clean_parent else target_name
        folder = self.registry.rename_move_folder(
            source_path=source_path,
            dest_parent_path=dest_parent_path,
            new_name=new_name,
        )
        if new_prefix != old_prefix:
            for child in self.registry.list_files_under_path(folder.path):
                suffix = child.path[len(folder.path):].lstrip('/')
                old_path = f'{old_prefix}/{suffix}' if suffix else old_prefix
                reason = 'move_to_distributions' if is_distribution_path(child.path) else 'move_folder'
                self._queue_cleanup_file(child, reason=reason, path=old_path)
                self._queue_reindex_file(child, reason='move_folder')
        return {
            'node_type': 'folder',
            'id': folder.id,
            'name': folder.name,
            'path': folder.path,
            'source_path': folder.source_path,
            'depth': folder.depth,
            'is_root': folder.is_root,
            'created_at': folder.created_at,
            'updated_at': folder.updated_at,
            'deleted_at': folder.deleted_at,
        }

    @shared_write
    def delete_node(self, path: str) -> dict:
        source_node = self.registry.get_node_by_path(path)
        if source_node is None:
            raise RuntimeError(f'Узел не найден: {path}')
        if hasattr(source_node, 'folder_id'):
            self._queue_cleanup_file(source_node, reason='delete', path=source_node.path)
            file_row = self.registry.delete_file(path)
            return {
                'node_type': 'file',
                'id': file_row.id,
                'path': file_row.path,
                'deleted_at': file_row.deleted_at,
            }
        for child in self.registry.list_files_under_path(source_node.path):
            self._queue_cleanup_file(child, reason='delete_folder', path=child.path)
        folder = self.registry.delete_folder(path)
        return {
            'node_type': 'folder',
            'id': folder.id,
            'path': folder.path,
            'deleted': True,
            'deleted_at': folder.deleted_at,
        }

    @shared_write
    def restore_node(self, path: str) -> dict:
        clean_path = str(path or '').strip().replace('\\', '/').strip('/')
        file_row = self.registry.get_file_by_path(clean_path)
        if file_row is not None and file_row.deleted_at:
            restored = self.registry.restore_file(clean_path)
            self._queue_reindex_file(restored, reason='restore')
            return {
                'node_type': 'file',
                'id': restored.id,
                'path': restored.path,
                'deleted_at': restored.deleted_at,
            }
        folder = self.registry.get_folder_by_path(clean_path, include_deleted=True)
        if folder is not None and folder.deleted_at:
            restored_folder = self.registry.restore_folder(clean_path)
            for child in self.registry.list_files_under_path(restored_folder.path):
                self._queue_reindex_file(child, reason='restore_folder')
            return {
                'node_type': 'folder',
                'id': restored_folder.id,
                'path': restored_folder.path,
                'deleted_at': restored_folder.deleted_at,
            }
        raise RuntimeError(f'Удалённый узел не найден: {path}')

    def list_trash(self, *, limit: int | None = 200) -> dict:
        items = self.registry.list_deleted_nodes(limit=limit)
        if self.shared_folders:
            items = [item for item in items if not self.shared_folders.is_expired(
                item['node_type'], item['id'], item['deleted_at'])]
        return {
            'items': items,
            'count': len(items),
        }

    def cancel_job(self, job_id: str) -> CloudDriveJob:
        job = self.registry.get_job(job_id)
        if job is None:
            raise RuntimeError(f'Job не найден: {job_id}')
        if job.job_type != 'bootstrap':
            raise RuntimeError(f'Cancel пока поддержан только для bootstrap jobs: {job.job_type}')
        progress = dict(job.progress or {})
        progress['cancel_requested'] = True
        if job.status == 'pending':
            progress['status'] = 'cancelled'
            progress['finished_at'] = datetime.now(timezone.utc).isoformat()
            return self.registry.update_job(job_id, status='cancelled', payload={'progress': progress}, last_error='cancelled_by_user')
        return self.registry.update_job(job_id, payload={'progress': progress})

    def retry_bootstrap_job(self, job_id: str) -> CloudDriveJob:
        job = self.registry.get_job(job_id)
        if job is None:
            raise RuntimeError(f'Job не найден: {job_id}')
        if job.job_type != 'bootstrap':
            raise RuntimeError(f'Retry пока поддержан только для bootstrap jobs: {job.job_type}')
        payload = dict(job.payload or {})
        return self.create_bootstrap_job(
            catalog_root=str(payload.get('catalog_root') or ''),
            max_files=payload.get('max_files'),
            import_files=bool(payload.get('import_files')),
        )

    def retry_job(self, job_id: str) -> CloudDriveJob:
        job = self.registry.get_job(job_id)
        if job is None:
            raise RuntimeError(f'Job не найден: {job_id}')
        if job.job_type == 'bootstrap':
            return self.retry_bootstrap_job(job_id)
        if job.job_type not in {'reindex', 'cleanup'}:
            raise RuntimeError(f'Retry не поддержан для job_type={job.job_type}')
        payload = dict(job.payload or {})
        if job.job_type == 'reindex':
            current = self.registry.get_file_by_id(job.file_id) if job.file_id else None
            if is_distribution_path(current.path if current else payload.get('path', '')):
                raise RuntimeError(_METADATA_ONLY_MESSAGE)
        progress = dict(payload.get('progress') or {})
        progress.update(
            {
                'status': 'pending',
                'retried_from_job_id': job.id,
                'queued_at': datetime.now(timezone.utc).isoformat(),
            }
        )
        payload['progress'] = progress
        payload['retried_from_job_id'] = job.id
        return self.registry.queue_job(
            job_type=job.job_type,
            file_id=job.file_id,
            version_id=job.version_id,
            payload=payload,
        )

    def recover_bootstrap_jobs(self) -> int:
        recovered = 0
        for job in self.list_bootstrap_jobs(limit=100):
            if job.status not in {'running', 'pending'}:
                continue
            progress = dict(job.progress or {})
            progress['status'] = 'stale'
            progress['error'] = 'server_restart_recovery'
            progress['finished_at'] = datetime.now(timezone.utc).isoformat()
            self.registry.update_job(job.id, status='failed', payload={'progress': progress}, last_error='server_restart_recovery')
            recovered += 1
        return recovered

    def run_reindex_job(self, job_id: str, *, index_config: Optional[Dict[str, object]] = None) -> CloudDriveJob:
        job = self.registry.get_job(job_id)
        if job is None:
            raise RuntimeError(f'Job не найден: {job_id}')
        if job.job_type not in {'reindex', 'cleanup'}:
            raise RuntimeError(f'run_reindex_job поддерживает только reindex/cleanup jobs: {job.job_type}')

        progress = dict(job.progress or {})
        progress.update(
            {
                'status': 'running',
                'started_at': datetime.now(timezone.utc).isoformat(),
            }
        )
        next_attempts = int(job.attempts or 0) if job.status == 'running' else int(job.attempts or 0) + 1
        self.registry.update_job(job.id, status='running', payload={'progress': progress}, attempts=next_attempts)

        try:
            if job.job_type == 'cleanup':
                deleted_points = 0
                if index_config:
                    entering_library = job.payload.get('reason') == 'move_to_distributions'
                    deleted_points = self._delete_index_vectors(
                        index_config=index_config,
                        payload_match=self._cleanup_payload_match(job),
                        wait=entering_library,
                    )
                    # The cache uses a stable cloud id. Returning a file to its
                    # original path must recreate vectors even with the same hash.
                    db_root = str(index_config.get('qdrant_db_path') or '').strip()
                    if entering_library and deleted_points and job.file_id and db_root:
                        state_path = Path(db_root) / 'index_state.db'
                        if state_path.is_file():
                            from ..index_state_db import IndexStateDB

                            cached_database(IndexStateDB, state_path).delete_entries([f'cloud:{job.file_id}'])
                progress.update(
                    {
                        'status': 'done',
                        'action': 'cleanup',
                        'path': str((job.payload or {}).get('path') or ''),
                        'deleted_points': int(deleted_points),
                        'finished_at': datetime.now(timezone.utc).isoformat(),
                    }
                )
                return self.registry.update_job(job.id, status='completed', payload={'progress': progress})

            file_row = self._resolve_job_file(job)
            # A job can predate the policy or a move. Check the current virtual
            # path before resolving storage, downloading a blob or loading a model.
            if is_distribution_path(file_row.path):
                progress.update({
                    'status': 'done', 'action': 'reindex', 'path': file_row.path,
                    'indexed': False, 'points_added': 0, 'skip_reason': 'metadata_only',
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                })
                return self.registry.update_job(job.id, status='completed', payload={'progress': progress})
            if file_row.deleted_at:
                raise RuntimeError(f'Файл удалён и не может быть переиндексирован: {file_row.path}')
            target_path, source_path_text, storage_ref, storage_origin, temp_dir = self._resolve_reindex_target_path(file_row)

            indexed = False
            points_added = 0
            try:
                if index_config:
                    indexed, points_added = self._run_indexer_for_file(
                        target_path=target_path,
                        file_row=file_row,
                        index_config=index_config,
                    )
            finally:
                if temp_dir is not None:
                    shutil.rmtree(temp_dir, ignore_errors=True)

            progress.update(
                {
                    'status': 'done',
                    'action': 'reindex',
                    'path': file_row.path,
                    'file_id': file_row.id,
                    'version_id': file_row.current_version_id,
                    'source_path': source_path_text,
                    'storage_key': file_row.storage_key,
                    'storage_path': storage_ref,
                    'storage_origin': storage_origin,
                    'indexed': bool(indexed),
                    'points_added': int(points_added),
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                }
            )
            return self.registry.update_job(job.id, status='completed', payload={'progress': progress})
        except Exception as exc:
            progress.update(
                {
                    'status': 'failed',
                    'error': str(exc),
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                }
            )
            self.registry.update_job(job.id, status='failed', payload={'progress': progress}, last_error=str(exc))
            raise

    def _resolve_reindex_target_path(self, file_row: Any) -> tuple[Path, str, str, str, Optional[Path]]:
        source_path_text = str(getattr(file_row, 'source_path', '') or '').strip()
        storage_key = str(getattr(file_row, 'storage_key', '') or '')
        storage_ref = str(self.storage.resolve_path(storage_key) or '').strip() if storage_key else ''

        if source_path_text:
            source_path = Path(source_path_text)
            if source_path.exists() and source_path.is_file():
                return source_path, source_path_text, storage_ref, 'source_path', None

        if storage_ref and not self._is_remote_storage_ref(storage_ref):
            storage_path = Path(storage_ref)
            if storage_path.exists() and storage_path.is_file():
                return storage_path, source_path_text, storage_ref, 'storage_path', None

        storage_exists = False
        if storage_key:
            try:
                storage_exists = bool(self.storage.exists(storage_key))
            except Exception:
                storage_exists = False
        if storage_exists:
            downloader = getattr(self.storage, 'download_file', None)
            if callable(downloader):
                temp_dir = Path(tempfile.mkdtemp(prefix='cloud-reindex-'))
                filename = Path(str(getattr(file_row, 'name', '') or Path(storage_key).name or 'object')).name
                target_path = temp_dir / filename
                try:
                    downloader(storage_key, target_path)
                except Exception:
                    shutil.rmtree(temp_dir, ignore_errors=True)
                    raise
                if target_path.exists() and target_path.is_file():
                    return target_path, source_path_text, storage_ref, 'storage_download', temp_dir
                shutil.rmtree(temp_dir, ignore_errors=True)
                raise RuntimeError(
                    f'Storage download не создал локальный файл для переиндексации: {getattr(file_row, "path", "")}'
                )
        if storage_exists and self._is_remote_storage_ref(storage_ref):
            raise RuntimeError(
                f'Файл доступен только в удалённом storage и не может быть переиндексирован локальным индексатором: '
                f'{getattr(file_row, "path", "")} ({storage_ref})'
            )
        raise RuntimeError(
            f'Файл отсутствует в source_path и local storage: {getattr(file_row, "path", "")} '
            f'(source_path={source_path_text or "-"}, storage_path={storage_ref or "-"})'
        )

    @staticmethod
    def _is_remote_storage_ref(value: str) -> bool:
        lowered = str(value or '').strip().lower()
        return lowered.startswith(('s3://', 'http://', 'https://'))

    def run_pending_reindex_jobs(self, *, index_config: Optional[Dict[str, object]] = None, limit: int = 5) -> list[CloudDriveJob]:
        completed: list[CloudDriveJob] = []
        if not self.registry.list_pending_jobs(job_types=['reindex', 'cleanup'], limit=1):
            return completed

        @cache
        def load_indexer():
            return self._build_shared_reindex_indexer(index_config or {})

        previous_shared = getattr(self, "_shared_reindex_loader", None)
        self._shared_reindex_loader = load_indexer
        try:
            for _ in range(max(1, int(limit or 1))):
                job = self.registry.claim_pending_job(
                    job_types=['reindex', 'cleanup'],
                    worker_id='nicegui-cloud-worker',
                    lease_seconds=900,
                )
                if job is None:
                    break
                try:
                    completed.append(self.run_reindex_job(job.id, index_config=index_config))
                except Exception as exc:
                    logger.warning("Cloud Drive reindex job %s failed: %s", job.id, exc)
                    failed = self.registry.get_job(job.id)
                    if failed is not None:
                        completed.append(failed)
        finally:
            self._shared_reindex_loader = previous_shared
        return completed

    def run_bootstrap_job(self, job_id: str) -> CloudDriveStats:
        job = self.registry.get_job(job_id)
        if job is None:
            raise RuntimeError(f'Job не найден: {job_id}')
        payload = dict(job.payload)
        catalog_root = str(payload.get('catalog_root') or '').strip()
        if not catalog_root:
            raise RuntimeError('В bootstrap job не задан catalog_root.')
        max_files_raw = payload.get('max_files')
        max_files = int(max_files_raw) if max_files_raw not in (None, '') else None
        import_files = bool(payload.get('import_files'))
        total_files = self._count_catalog_files(Path(catalog_root), int(max_files or 0))
        self.registry.update_job(
            job_id,
            status='running',
            payload={
                'progress': {
                    'status': 'running',
                    'catalog': catalog_root,
                    'import_files': import_files,
                    'limit_value': int(max_files or 0),
                    'total_files': int(total_files),
                    'imported_files': 0,
                    'imported_folders': 0,
                    'current_path': catalog_root,
                    'started_at': datetime.now(timezone.utc).isoformat(),
                },
            },
        )

        def on_progress(progress_payload: Dict[str, object]) -> None:
            current_job = self.registry.get_job(job_id)
            progress = dict(current_job.progress if current_job else {})
            if progress.get('cancel_requested'):
                raise CloudDriveJobCancelled('cancelled_by_user')
            progress.update(progress_payload)
            progress['status'] = 'running'
            self.registry.update_job(job_id, status='running', payload={'progress': progress})

        def should_continue() -> bool:
            current_job = self.registry.get_job(job_id)
            if current_job is None:
                return False
            return not bool(dict(current_job.progress or {}).get('cancel_requested'))

        _CATALOG_WAIT_SEC = 60
        try:
            while not Path(catalog_root).is_dir():
                current_job = self.registry.get_job(job_id)
                if current_job is None or dict(current_job.progress or {}).get('cancel_requested'):
                    raise CloudDriveJobCancelled('cancelled_by_user')
                logger.warning(
                    "bootstrap: каталог недоступен %s — жду %ds...",
                    catalog_root, _CATALOG_WAIT_SEC,
                )
                self.registry.update_job(
                    job_id, status='running',
                    payload={'progress': {
                        'status': 'waiting_catalog',
                        'catalog': catalog_root,
                        'started_at': datetime.now(timezone.utc).isoformat(),
                    }},
                )
                time.sleep(_CATALOG_WAIT_SEC)

            stats = self.bootstrap_from_catalog(
                catalog_root,
                max_files=max_files,
                import_files=import_files,
                progress_callback=on_progress,
                should_continue=should_continue,
            )
            current_job = self.registry.get_job(job_id)
            progress = dict(current_job.progress if current_job else {})
            progress.update(
                {
                    'status': 'done',
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                }
            )
            self.registry.update_job(job_id, status='completed', payload={'progress': progress})
            return stats
        except CloudDriveJobCancelled as exc:
            current_job = self.registry.get_job(job_id)
            progress = dict(current_job.progress if current_job else {})
            progress.update(
                {
                    'status': 'cancelled',
                    'error': str(exc),
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                }
            )
            self.registry.update_job(job_id, status='cancelled', payload={'progress': progress}, last_error=str(exc))
            raise
        except Exception as exc:
            current_job = self.registry.get_job(job_id)
            progress = dict(current_job.progress if current_job else {})
            progress.update(
                {
                    'status': 'error',
                    'error': str(exc),
                    'finished_at': datetime.now(timezone.utc).isoformat(),
                }
            )
            self.registry.update_job(job_id, status='failed', payload={'progress': progress}, last_error=str(exc))
            raise

    def _count_catalog_files(self, catalog_root: Path, limit_value: int) -> int:
        total = 0
        for _dirpath, _dirnames, filenames in __import__('os').walk(catalog_root):
            total += len(filenames)
            if limit_value > 0 and total >= limit_value:
                return limit_value
        return total

    def _ensure_folder_path(self, target_path: str, *, source_path: str = '') -> Any:
        self.registry.ensure_root_folder(root_name='Cloud Drive')
        clean_target = str(target_path or '').strip().replace('\\', '/').strip('/')
        root = self.registry.get_root_folder()
        if root is None:
            raise RuntimeError('Cloud Drive root не создан.')
        if not clean_target:
            return root
        current = root
        parts = [part for part in clean_target.split('/') if part]
        for idx, part in enumerate(parts, 1):
            folder_path = '/'.join(parts[:idx])
            existing = self.registry.get_folder_by_path(folder_path)
            if existing is not None:
                current = existing
                continue
            folder_source = str(Path(source_path) / Path(*parts[:idx])) if source_path else ''
            current = self.registry.upsert_folder(
                path=folder_path,
                name=part,
                parent_id=current.id,
                depth=idx,
                source_path=folder_source,
            )
        return current

    @shared_write
    def import_from_folder(
        self,
        *,
        source_path: str,
        target_path: str = '',
        import_files: bool = True,
        max_files: Optional[int] = None,
        progress_callback: Optional[Callable[[Dict[str, object]], None]] = None,
        should_continue: Optional[Callable[[], bool]] = None,
    ) -> dict:
        source_root = Path(str(source_path or '').strip()).expanduser()
        if not source_root.exists() or not source_root.is_dir():
            raise RuntimeError(f'Import source каталог не найден: {source_root}')
        clean_target = str(target_path or '').strip().replace('\\', '/').strip('/')
        target_root = self._ensure_folder_path(clean_target)
        imported_files = 0
        imported_folders = 0
        skipped_files = 0
        failed_files = 0
        queued_reindex = 0
        progress_seq = 0
        folder_cache: dict[Path, str] = {source_root: target_root.id}

        def emit_progress(kind: str, *, current_path: str = '', done: bool = False) -> None:
            nonlocal progress_seq
            if progress_callback is None:
                return
            progress_seq += 1
            progress_callback(
                {
                    'kind': kind,
                    'done': done,
                    'source_path': str(source_root),
                    'target_path': clean_target,
                    'import_files': import_files,
                    'imported_files': imported_files,
                    'imported_folders': imported_folders,
                    'skipped_files': skipped_files,
                    'failed_files': failed_files,
                    'queued_reindex': queued_reindex,
                    'current_path': current_path,
                    'sequence': progress_seq,
                }
            )

        def target_for(rel: Path) -> str:
            rel_text = str(rel).replace('\\', '/').strip('/')
            if not clean_target:
                return rel_text
            return f'{clean_target}/{rel_text}' if rel_text else clean_target

        emit_progress('start', current_path=str(source_root))
        import os as _os  # noqa: PLC0415

        for dirpath, dirnames, filenames in _os.walk(source_root):
            if should_continue is not None and not should_continue():
                raise CloudDriveJobCancelled('cancelled_by_user')
            base = Path(dirpath)
            rel_base = base.relative_to(source_root)
            base_id = folder_cache.get(base)
            if base_id is None:
                parent = base.parent if base.parent in folder_cache else source_root
                parent_id = folder_cache[parent]
                folder_path = target_for(rel_base)
                folder = self.registry.upsert_folder(
                    path=folder_path,
                    name=base.name,
                    parent_id=parent_id,
                    depth=len([part for part in folder_path.split('/') if part]),
                    source_path=str(base),
                )
                base_id = folder.id
                folder_cache[base] = base_id
                imported_folders += 1

            for dirname in sorted(dirnames):
                child = base / dirname
                rel_child = child.relative_to(source_root)
                child_path = target_for(rel_child)
                folder = self.registry.upsert_folder(
                    path=child_path,
                    name=dirname,
                    parent_id=base_id,
                    depth=len([part for part in child_path.split('/') if part]),
                    source_path=str(child),
                )
                folder_cache[child] = folder.id
                imported_folders += 1
                if imported_folders == 1 or imported_folders % 25 == 0:
                    emit_progress('folder', current_path=str(child))

            known_mtimes = self.registry.get_file_mtimes_in_folder(base_id)
            for filename in sorted(filenames):
                if should_continue is not None and not should_continue():
                    raise CloudDriveJobCancelled('cancelled_by_user')
                file_path = base / filename
                rel_file = file_path.relative_to(source_root)
                target_file_path = target_for(rel_file)
                try:
                    st = file_path.stat()
                    file_mtime = st.st_mtime
                    file_size = st.st_size
                except OSError as exc:
                    failed_files += 1
                    logger.warning("import source: не могу прочитать stat %s — %s", file_path, exc)
                    continue

                known = known_mtimes.get(filename)
                if known is not None:
                    stored_mtime, stored_size = known
                    if stored_mtime != 0.0 and abs(file_mtime - stored_mtime) < 1e-3 and file_size == stored_size:
                        skipped_files += 1
                        continue

                try:
                    checksum = compute_file_checksum(file_path)
                    storage_key = self._immutable_storage_key(checksum=checksum, filename=filename)
                    if import_files and not self.storage.exists(storage_key):
                        self.storage.put_file(file_path, storage_key)
                    existing = self.registry.get_file_by_path(target_file_path)
                    file_row = self.registry.upsert_file(
                        folder_id=base_id,
                        path=target_file_path,
                        name=filename,
                        storage_key=storage_key,
                        mime_type=guess_mime_type(file_path),
                        size_bytes=file_size,
                        checksum=checksum,
                        source_path=str(file_path),
                        source_mtime=file_mtime,
                    )
                    imported_files += 1
                    changed = (
                        existing is None
                        or existing.current_version_id != file_row.current_version_id
                        or existing.deleted_at != ''
                    )
                    if changed and not is_distribution_path(file_row.path):
                        if import_files:
                            check_incoming(file_path, filename, checksum)
                        self._queue_reindex_file(file_row, reason='import')
                        queued_reindex += 1
                    if imported_files == 1 or imported_files % 25 == 0:
                        emit_progress('file', current_path=str(file_path))
                    if max_files is not None and imported_files >= max_files:
                        emit_progress('done', current_path=str(file_path), done=True)
                        return {
                            'source_path': str(source_root),
                            'target_path': clean_target,
                            'import_files': bool(import_files),
                            'imported_files': imported_files,
                            'imported_folders': imported_folders,
                            'skipped_files': skipped_files,
                            'failed_files': failed_files,
                            'queued_reindex': queued_reindex,
                            'limited': True,
                        }
                except Exception as exc:
                    failed_files += 1
                    logger.warning("import source: пропускаю %s — %s", file_path, exc)

        emit_progress('done', current_path=str(source_root), done=True)
        return {
            'source_path': str(source_root),
            'target_path': clean_target,
            'import_files': bool(import_files),
            'imported_files': imported_files,
            'imported_folders': imported_folders,
            'skipped_files': skipped_files,
            'failed_files': failed_files,
            'queued_reindex': queued_reindex,
            'limited': False,
        }

    @shared_write
    def bootstrap_from_catalog(
        self,
        catalog_root: str,
        *,
        max_files: Optional[int] = None,
        import_files: bool = False,
        progress_callback: Optional[Callable[[Dict[str, object]], None]] = None,
        should_continue: Optional[Callable[[], bool]] = None,
    ) -> CloudDriveStats:
        root = Path(catalog_root)
        if not root.exists() or not root.is_dir():
            raise RuntimeError(f'Каталог не найден: {root}')
        root_folder = self.registry.ensure_root_folder(root_name=root.name or 'root', source_path=str(root))
        imported = 0
        imported_folders = 1
        folder_cache: Dict[Path, str] = {root: root_folder.id}
        progress_seq = 0

        def emit_progress(kind: str, *, current_path: str = '', done: bool = False) -> None:
            nonlocal progress_seq
            if progress_callback is None:
                return
            progress_seq += 1
            progress_callback(
                {
                    'kind': kind,
                    'done': done,
                    'imported_files': imported,
                    'imported_folders': imported_folders,
                    'current_path': current_path,
                    'import_files': import_files,
                    'max_files': max_files,
                    'sequence': progress_seq,
                }
            )

        emit_progress('start', current_path=str(root))
        skipped_files = 0

        import os as _os  # noqa: PLC0415

        for dirpath, dirnames, filenames in _os.walk(root):
            if should_continue is not None and not should_continue():
                raise CloudDriveJobCancelled('cancelled_by_user')
            base = Path(dirpath)

            # ── Level 1: directory mtime check ──────────────────────────────
            # If the directory's mtime hasn't changed since last scan, no file
            # inside it was added, deleted, or renamed → skip the whole subtree.
            try:
                dir_mtime = base.stat().st_mtime
            except OSError:
                dir_mtime = 0.0

            base_id = folder_cache.get(base)
            if base_id is None:
                rel_base = base.relative_to(root)
                parent = base.parent if base.parent in folder_cache else root
                parent_id = folder_cache[parent]
                base_folder = self.registry.upsert_folder(
                    path=str(rel_base).replace('\\', '/'),
                    name=base.name,
                    parent_id=parent_id,
                    depth=len(rel_base.parts),
                    source_path=str(base),
                )
                base_id = base_folder.id
                folder_cache[base] = base_id
                imported_folders += 1
                if imported_folders % 25 == 0:
                    emit_progress('folder', current_path=str(base))
            else:
                stored_dir_mtime = self.registry.get_folder_source_mtime(base_id)
                if not import_files and stored_dir_mtime != 0.0 and abs(dir_mtime - stored_dir_mtime) < 1e-3:
                    # Directory unchanged — skip all files, but still recurse
                    # into subdirs (os.walk continues naturally; subdir mtimes
                    # are checked individually when we reach them).
                    skipped_files += len(filenames)
                    continue
                # Directory changed — update stored mtime after processing files
                # (done below after the file loop)

            for dirname in sorted(dirnames):
                child = base / dirname
                rel_child = child.relative_to(root)
                folder = self.registry.upsert_folder(
                    path=str(rel_child).replace('\\', '/'),
                    name=dirname,
                    parent_id=base_id,
                    depth=len(rel_child.parts),
                    source_path=str(child),
                )
                folder_cache[child] = folder.id
                imported_folders += 1
                if imported_folders % 25 == 0:
                    emit_progress('folder', current_path=str(child))

            # ── Level 2: file mtime + size check ────────────────────────────
            # Fetch all known mtime/size for files in this folder in one query.
            known_mtimes = self.registry.get_file_mtimes_in_folder(base_id)

            for filename in sorted(filenames):
                if should_continue is not None and not should_continue():
                    raise CloudDriveJobCancelled('cancelled_by_user')
                file_path = base / filename
                rel_file = file_path.relative_to(root)

                try:
                    st = file_path.stat()
                    file_mtime = st.st_mtime
                    file_size = st.st_size
                except OSError:
                    file_mtime, file_size = 0.0, 0

                known = known_mtimes.get(filename)
                if known is not None and not import_files:
                    stored_mtime, stored_size = known
                    if (
                        stored_mtime != 0.0
                        and abs(file_mtime - stored_mtime) < 1e-3
                        and file_size == stored_size
                    ):
                        # File unchanged — skip content read and upsert entirely
                        skipped_files += 1
                        continue

                # File is new or modified — compute checksum and upsert
                try:
                    checksum = compute_file_checksum(file_path)
                    storage_key = self._immutable_storage_key(checksum=checksum, filename=filename)
                    if import_files and not self.storage.exists(storage_key):
                        self.storage.put_file(file_path, storage_key)
                    if import_files and not is_distribution_path(str(rel_file)):
                        check_incoming(file_path, filename, checksum)
                    self.registry.upsert_file(
                        folder_id=base_id,
                        path=str(rel_file).replace('\\', '/'),
                        name=filename,
                        storage_key=storage_key,
                        mime_type=guess_mime_type(file_path),
                        size_bytes=file_size,
                        checksum=checksum,
                        source_path=str(file_path),
                        source_mtime=file_mtime,
                    )
                    imported += 1
                    if imported == 1 or imported % 25 == 0:
                        emit_progress('file', current_path=str(file_path))
                    if max_files is not None and imported >= max_files:
                        emit_progress('done', current_path=str(file_path), done=True)
                        return self.registry.stats()
                except CloudDriveJobCancelled:
                    raise
                except Exception as _file_exc:
                    logger.warning("bootstrap: пропускаю %s — %s", file_path, _file_exc)

            # Update stored dir mtime so next scan can skip this directory if unchanged
            if base_id is not None:
                self.registry.update_folder_mtime(base_id, dir_mtime)
        emit_progress('done', current_path=str(root), done=True)
        return self.registry.stats()

    def enqueue_reindex(self, path: str) -> CloudDriveJob:
        file_row = self.registry.get_file_by_path(path)
        if file_row is None:
            raise RuntimeError(f'Файл не найден в registry: {path}')
        job = self._queue_reindex_file(file_row, reason='manual')
        if job is None:
            raise RuntimeError(_METADATA_ONLY_MESSAGE)
        return job

    def _queue_reindex_file(self, file_row, *, reason: str) -> Optional[CloudDriveJob]:
        if is_distribution_path(file_row.path):
            return None
        return self.registry.queue_job(
            job_type='reindex',
            file_id=file_row.id,
            version_id=file_row.current_version_id,
            payload=reindex_payload(file_row.path, file_row.storage_key, file_row.source_path, reason),
        )

    def _queue_cleanup_file(self, file_row, *, reason: str, path: str) -> Optional[CloudDriveJob]:
        # Use the old path: a move into the library must still clear vectors.
        if is_distribution_path(path):
            return None
        return self.registry.queue_job(
            job_type='cleanup',
            file_id=file_row.id,
            version_id=file_row.current_version_id,
            payload={
                'path': path,
                'storage_key': file_row.storage_key,
                'source_path': file_row.source_path,
                'reason': reason,
                'progress': {
                    'status': 'pending',
                    'action': 'cleanup',
                    'path': path,
                    'reason': reason,
                },
            },
        )

    def _resolve_job_file(self, job: CloudDriveJob):
        file_row = self.registry.get_file_by_id(job.file_id) if job.file_id else None
        if file_row is None:
            file_row = self.registry.get_file_by_path(str((job.payload or {}).get('path') or ''))
        if file_row is None:
            raise RuntimeError(f'Файл job не найден: {job.file_id or (job.payload or {}).get("path") or ""}')
        return file_row

    def _cloud_state_key(self, file_row) -> str:
        return f"cloud:{file_row.id}"

    def _cloud_payload(self, file_row) -> Dict[str, Any]:
        return {
            'cloud_file_id': file_row.id,
            'cloud_version_id': file_row.current_version_id,
            'cloud_path': file_row.path,
            'storage_key': file_row.storage_key,
            'source_path': file_row.source_path,
            'source': 'cloud_drive',
        }

    def _cleanup_payload_match(self, job: CloudDriveJob) -> Dict[str, Any]:
        if job.file_id:
            return {'cloud_file_id': job.file_id}
        path = str((job.payload or {}).get('path') or '').strip()
        return {'cloud_path': path} if path else {}

    def _run_indexer_for_file(self, *, target_path: Path, file_row, index_config: Dict[str, object]) -> tuple[bool, int]:
        if not str(index_config.get('qdrant_db_path') or '').strip() and not str(index_config.get('qdrant_url') or '').strip():
            return False, 0
        catalog_root = Path(str(index_config.get('catalog_path') or ''))
        logical_path = file_row.path
        index_root = target_path.parent
        if str(catalog_root).strip() and catalog_root.exists():
            try:
                target_path.resolve().relative_to(catalog_root.resolve())
                index_root = catalog_root
                logical_path = None
            except Exception:
                index_root = target_path.parent
        load_shared = getattr(self, "_shared_reindex_loader", None)
        shared_indexer = load_shared() if load_shared else None
        indexer = (
            shared_indexer
            if shared_indexer is not None and self._indexer_root_matches(shared_indexer, index_root)
            else self._build_reindex_indexer(index_config, index_root)
        )
        before = int(indexer.point_count)
        payload_extra = self._cloud_payload(file_row)
        indexer.process_file(
            target_path,
            logical_path=logical_path,
            state_key=self._cloud_state_key(file_row),
            payload_extra=payload_extra,
            fingerprint_override=str(file_row.checksum or ''),
            delete_payload_match={'cloud_file_id': file_row.id},
        )
        return True, max(0, int(indexer.point_count) - before)

    def _build_shared_reindex_indexer(self, index_config: Dict[str, object]):
        catalog_root_value = str(index_config.get('catalog_path') or '').strip()
        if not catalog_root_value:
            return None
        catalog_root = Path(catalog_root_value)
        if not catalog_root.exists():
            return None
        if not str(index_config.get('qdrant_db_path') or '').strip() and not str(index_config.get('qdrant_url') or '').strip():
            return None
        return self._build_reindex_indexer(index_config, catalog_root)

    @staticmethod
    def _indexer_root_matches(indexer, index_root: Path) -> bool:  # noqa: ANN001
        try:
            return Path(indexer.catalog_path).resolve() == index_root.resolve()
        except Exception:
            return False

    @staticmethod
    def _build_reindex_indexer(index_config: Dict[str, object], index_root: Path):
        from rag_catalog.core.index_rag import RAGIndexer

        return RAGIndexer(
            catalog_path=str(index_root),
            qdrant_db_path=str(index_config.get('qdrant_db_path') or ''),
            embedding_model=str(index_config.get('embedding_model') or 'sentence-transformers/all-MiniLM-L6-v2'),
            collection_name=resolve_collection_name_from_config(index_config),
            vector_size=int(index_config.get('vector_size') or 384),
            chunk_size=int(index_config.get('chunk_size') or 500),
            chunk_overlap=int(index_config.get('chunk_overlap') or 100),
            chunk_group_size=int(index_config.get('chunk_group_size') or 4),
            batch_size=int(index_config.get('batch_size') or index_config.get('index_batch_size') or 64),
            recreate_collection=False,
            skip_ocr=bool(index_config.get('skip_ocr_in_index') or index_config.get('index_skip_ocr')),
            max_chunks_per_file=int(index_config.get('index_max_chunks') or 0),
            read_workers=1,
            use_onnx=bool(index_config.get('use_onnx') or False),
            qdrant_url=str(index_config.get('qdrant_url') or ''),
            telemetry_db_path=str(index_config.get('telemetry_db_path') or ''),
            small_office_mb=float(index_config.get('small_office_mb') or 20.0),
            small_pdf_mb=float(index_config.get('small_pdf_mb') or 50.0),
            synonym_map=dict(index_config.get('synonym_map') or {}),
            ollama_url=str(index_config.get('ollama_url') or 'http://localhost:11434'),
            ocr_tesseract_cmd=str(index_config.get('ocr_tesseract_cmd') or ''),
            ocr_poppler_bin=str(index_config.get('ocr_poppler_bin') or ''),
            ocr_pdf_batch_pages=int(index_config.get('ocr_pdf_batch_pages') or 8),
            ocr_rapid_fallback_enabled=bool(index_config.get('ocr_rapid_fallback_enabled', True)),
            qdrant_timeout_sec=int(index_config.get('qdrant_timeout_sec') or 60),
            ocr_max_image_pages=int(index_config.get('ocr_max_image_pages') or 50),
            min_chunk_chars=int(index_config.get('index_min_chunk_chars') or 120),
            fulltext_enabled=bool(index_config.get('retrieval_fulltext_enabled') or False),
        )

    def _delete_index_vectors(
        self, *, index_config: Dict[str, object], payload_match: Dict[str, Any], wait: bool = False,
    ) -> int:
        if not payload_match:
            return 0
        qdrant_db_path = str(index_config.get('qdrant_db_path') or '').strip()
        qdrant_url = str(index_config.get('qdrant_url') or '').strip()
        collection_name = resolve_collection_name_from_config(index_config)
        if not qdrant_db_path and not qdrant_url:
            return 0
        try:
            from qdrant_client.models import FieldCondition, Filter, FilterSelector, MatchValue

            from rag_catalog.core.qdrant_connection import create_qdrant_client

            client = create_qdrant_client(
                url=qdrant_url,
                timeout=int(index_config.get('qdrant_timeout_sec') or 60),
            ) if qdrant_url else create_qdrant_client(
                path=qdrant_db_path,
                timeout=int(index_config.get('qdrant_timeout_sec') or 60),
            )
            conditions = [
                FieldCondition(key=str(key), match=MatchValue(value=value))
                for key, value in payload_match.items()
                if value not in (None, '')
            ]
            if not conditions:
                return 0
            client.delete(
                collection_name=collection_name,
                wait=wait,
                timeout=int(index_config.get('qdrant_timeout_sec') or 60),
                points_selector=FilterSelector(filter=Filter(must=conditions)),
            )
            return -1
        except Exception as exc:
            if not wait:
                return 0
            raise RuntimeError(f'Не удалось удалить записи из поискового индекса: {exc}') from exc
