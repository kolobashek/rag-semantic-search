from __future__ import annotations

import os
import sqlite3
import stat
import sys
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from index_rag import PAYLOAD_SCHEMA_VERSION, RAGIndexer
from rag_catalog.core.extractors import (
    ExtractedDocument,
    TextBlock,
    UnreadableSourceError,
    document_from_legacy_text,
)
from rag_catalog.core.index_rag import _configure_forced_replacement, _resolve_local_model_reference
from rag_catalog.core.index_state_db import IndexStateDB
from rag_catalog.core.indexing import stage_runner
from rag_catalog.core.indexing.stage_runner import (
    _encode_with_transient_retry,
    _normalize_only_path_key,
    _task_matches_only_paths,
    _task_only_path_keys,
    _wait_for_reader_thread,
)
from rag_catalog.core.telemetry_db import TelemetryDB


class _FakeVec:
    def __init__(self, vals):
        self.vals = vals

    def tolist(self):
        return list(self.vals)


class _FakeEmbedder:
    def encode(self, chunks, normalize_embeddings=True, batch_size=256, show_progress_bar=False):
        return [_FakeVec([0.1, 0.2, 0.3]) for _ in chunks]


def test_embedding_model_reference_resolves_cached_snapshot(monkeypatch, tmp_path: Path) -> None:
    cached = tmp_path / "snapshot"
    cached.mkdir()
    seen: dict[str, object] = {}

    def _snapshot_download(**kwargs):
        seen.update(kwargs)
        return cached

    monkeypatch.setitem(sys.modules, "huggingface_hub", SimpleNamespace(snapshot_download=_snapshot_download))

    assert _resolve_local_model_reference("intfloat/multilingual-e5-small") == str(cached)
    assert seen == {"repo_id": "intfloat/multilingual-e5-small", "local_files_only": True}


def test_embedding_model_reference_never_falls_back_to_network(monkeypatch) -> None:
    def _missing_snapshot(**_kwargs):
        raise FileNotFoundError("not cached")

    monkeypatch.setitem(sys.modules, "huggingface_hub", SimpleNamespace(snapshot_download=_missing_snapshot))

    with pytest.raises(RuntimeError, match="сетевой fallback отключен"):
        _resolve_local_model_reference("missing/model")


def test_embedding_retries_transient_onnx_decode_error_with_smaller_batch(monkeypatch) -> None:
    class _FlakyEmbedder:
        def __init__(self) -> None:
            self.batch_sizes: list[int] = []

        def encode(self, chunks, **kwargs):
            self.batch_sizes.append(int(kwargs["batch_size"]))
            if len(self.batch_sizes) == 1:
                raise UnicodeDecodeError("utf-8", b"\xc3", 0, 1, "invalid continuation byte")
            return [_FakeVec([0.1, 0.2, 0.3]) for _ in chunks]

    embedder = _FlakyEmbedder()
    monkeypatch.setattr(stage_runner.time, "sleep", lambda _seconds: None)

    vectors = _encode_with_transient_retry(
        embedder,
        ["passage: документ"],
        initial_batch_size=64,
        logger=stage_runner.logging.getLogger(__name__),
    )

    assert len(vectors) == 1
    assert embedder.batch_sizes == [64, 32]


def test_embedding_retry_does_not_mask_unrelated_errors() -> None:
    class _BrokenEmbedder:
        def encode(self, _chunks, **_kwargs):
            raise RuntimeError("model contract mismatch")

    with pytest.raises(RuntimeError, match="model contract mismatch"):
        _encode_with_transient_retry(
            _BrokenEmbedder(),
            ["passage: документ"],
            initial_batch_size=64,
            logger=stage_runner.logging.getLogger(__name__),
        )


def test_only_path_filter_matches_windows_and_posix_forms() -> None:
    allowed = {_normalize_only_path_key(r"O:\Обмен\docs\a.pdf")}
    assert _task_matches_only_paths({"state_key": "O:/Обмен/docs/a.pdf"}, allowed)
    assert not _task_matches_only_paths({"state_key": r"O:\Обмен\docs\b.pdf"}, allowed)


def test_only_path_keys_expose_the_exact_inventory_matches() -> None:
    item = {
        "state_key": r"O:\Обмен\archive.zip::docs\a.xlsx",
        "source_path": "O:/Обмен/archive.zip",
        "relative_path": "archive.zip::docs/a.xlsx",
    }

    assert _task_only_path_keys(item) == {
        _normalize_only_path_key(r"O:\Обмен\archive.zip::docs\a.xlsx"),
        _normalize_only_path_key(r"O:\Обмен\archive.zip"),
        _normalize_only_path_key(r"archive.zip::docs\a.xlsx"),
    }


def test_stage_pipeline_keeps_only_bounded_work_in_flight() -> None:
    consumed = 0
    total = 100
    max_in_flight = 4

    def items():
        nonlocal consumed
        for item_id in range(total):
            consumed += 1
            yield {"id": item_id}

    with ThreadPoolExecutor(max_workers=2) as pool:
        completed = stage_runner._bounded_executor_results(
            pool,
            lambda item: int(item["id"]),
            items(),
            max_in_flight=max_in_flight,
        )
        yielded = 0
        for future, source_item in completed:
            assert future.result() == int(source_item["id"])
            yielded += 1
            assert consumed - yielded <= max_in_flight

    assert yielded == total
    assert consumed == total


def test_reader_wait_observes_cancel_without_waiting_for_file_timeout(monkeypatch) -> None:
    class _BusyThread:
        def is_alive(self) -> bool:
            return True

        def join(self, timeout=None) -> None:  # noqa: ANN001
            assert timeout is not None

    monkeypatch.setattr(stage_runner, "read_indexer_control", lambda: {"command": "cancel"})

    assert _wait_for_reader_thread(_BusyThread(), timeout_sec=600) == "cancel"


class _FakeQdrant:
    def __init__(self) -> None:
        self.points_count = 0
        self.points = []
        self.upsert_calls = 0

    def upsert(self, collection_name, points):
        self.upsert_calls += 1
        self.points_count += len(points)
        self.points.extend(points)

    def get_collection(self, collection_name):
        return SimpleNamespace(points_count=self.points_count)


class _FakeStateDB:
    def __init__(self) -> None:
        self.entries: dict[str, dict] = {}
        self.failures: dict[str, dict] = {}

    def get_entry(self, full_path: str):
        row = self.entries.get(full_path)
        return dict(row) if row else None

    def entries_snapshot(self):
        return {key: dict(value) for key, value in self.entries.items()}

    def upsert_many(self, entries):
        for entry in entries:
            key = str(entry.get("full_path") or "")
            if key:
                self.entries[key] = dict(entry)

    def record_failed_path(self, full_path: str, *, fingerprint: str = "", error: str = "", **_kwargs):
        row = self.failures.get(full_path, {"retry_count": 0})
        row = {
            "full_path": full_path,
            "fingerprint": fingerprint,
            "last_error": error,
            "retry_count": int(row.get("retry_count") or 0) + 1,
            "next_retry_at": time.time() + 300,
        }
        self.failures[full_path] = row
        return dict(row)

    def clear_failed_path(self, full_path: str):
        return 1 if self.failures.pop(full_path, None) else 0

    def is_failed_retry_due(self, full_path: str):
        row = self.failures.get(full_path)
        return not row or float(row.get("next_retry_at") or 0) <= time.time()

    def find_by_content_hash(self, content_hash: str, *, exclude_path: str = ""):
        for key, row in self.entries.items():
            if key != exclude_path and row.get("content_hash") == content_hash:
                return dict(row)
        return None

    def list_entries_by_prefix(self, prefix: str):
        return sorted(key for key in self.entries if key.startswith(prefix))

    def delete_entries(self, paths):
        count = 0
        for path in paths:
            if self.entries.pop(str(path), None) is not None:
                count += 1
        return count


def _make_indexer(tmp_path: Path, extracted_text: str) -> RAGIndexer:
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.current_stage = "small"
    idx.catalog_path = tmp_path
    idx.collection_name = "catalog"
    idx.chunk_size = 500
    idx.chunk_overlap = 100
    idx.batch_size = 1000
    idx.max_chunks_per_file = 0
    idx.read_workers = 1
    idx.metadata_only_extensions = set()
    idx.state_db = _FakeStateDB()
    idx._points_buffer = []
    idx.point_count = 0
    idx.payload_schema_version = PAYLOAD_SCHEMA_VERSION
    idx.run_id = ""
    idx._run_deleted_files = 0
    idx.small_office_mb = 20.0
    idx.small_pdf_mb = 2.0
    idx.skip_ocr = False
    idx.synonym_map = {}
    idx.embedder = _FakeEmbedder()
    idx.qdrant = _FakeQdrant()
    idx._delete_file_vectors = lambda _p: None
    idx._cleanup_deleted_files = lambda _files: 0
    idx._extract_doc = lambda _p: extracted_text
    idx._extract_docx = lambda _p: extracted_text
    idx._extract_docx_document = lambda _p: document_from_legacy_text(extracted_text)
    idx._extract_spreadsheet = lambda _p: extracted_text
    idx._extract_spreadsheet_document = lambda _p: document_from_legacy_text(extracted_text)
    idx._extract_rtf = lambda _p: extracted_text
    idx._extract_pptx = lambda _p: extracted_text
    idx._extract_pptx_document = lambda _p: document_from_legacy_text(extracted_text)
    idx._extract_pdf = lambda _p: extracted_text
    idx._extract_pdf_document = lambda _p: document_from_legacy_text(extracted_text)
    idx._extract_text = lambda p: p.read_text(encoding="utf-8")
    idx._extract_csv = lambda p: p.read_text(encoding="utf-8")
    idx._extract_html = lambda p: p.read_text(encoding="utf-8")
    return idx


def test_structured_chunking_coalesces_rows_and_drops_isolated_fragments(tmp_path: Path) -> None:
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.min_chunk_chars = 120
    rows = tuple(
        TextBlock(text=f"Строка {number}: Спецмайнинг реквизиты и данные документа", sheet="Лист1", row_start=number, row_end=number)
        for number in range(1, 5)
    )
    document = ExtractedDocument(
        blocks=(
            TextBlock(text="смотренных.", page=1),
            TextBlock(text="Полный содержательный абзац " * 8, page=2),
            *rows,
        )
    )

    chunks = idx._chunk_text_with_provenance(document)

    assert all(len(item["text"]) >= 120 for item in chunks)
    assert all("смотренных" not in item["text"] for item in chunks)
    sheet_chunk = next(item for item in chunks if item["block"].sheet == "Лист1")
    assert sheet_chunk["block"].row_start == 1
    assert sheet_chunk["block"].row_end == 4
    provenance = idx._chunk_provenance(
        chunk=sheet_chunk["text"],
        chunk_index=0,
        doc_id="sheet-doc",
        block=sheet_chunk["block"],
    )
    assert provenance["row_start"] == 1
    assert provenance["row_end"] == 4
    assert provenance["provenance"]["row_end"] == 4
    assert idx._spreadsheet_payload_fields("xlsx") == {
        "spreadsheet_payload_schema_version": 2
    }
    assert idx._spreadsheet_payload_fields("pdf") == {}


def test_short_whole_document_is_not_discarded(tmp_path: Path) -> None:
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.min_chunk_chars = 120

    chunks = idx._chunk_text_with_provenance(ExtractedDocument(blocks=(TextBlock(text="Краткая записка"),)))

    assert [item["text"] for item in chunks] == ["Краткая записка"]


def test_structured_chunking_drops_separator_only_split_fragments(tmp_path: Path) -> None:
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.min_chunk_chars = 120
    useful = "Содержательный фрагмент таблицы " * 8
    idx._chunk_text = lambda _text: [useful, "-" * 160]

    chunks = idx._chunk_text_with_provenance(
        ExtractedDocument(blocks=(TextBlock(text=useful + "\n" + "-" * 160, sheet="Лист1"),))
    )

    assert [item["text"] for item in chunks] == [useful.strip()]


def test_small_stage_file_without_content_is_marked_empty_for_retry(tmp_path: Path) -> None:
    p = tmp_path / "a.docx"
    p.write_text("dummy", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    stats = idx.index_directory(stage="small")
    key = str(p)
    row = idx.state_db.get_entry(key)
    assert row["stage"] == "empty"
    assert row["indexed_stage"] == "small"
    assert row["status"] == "empty"
    assert stats["processed_files"] >= 1


def test_metadata_stage_does_not_open_files_for_document_properties(tmp_path: Path, monkeypatch) -> None:
    p = tmp_path / "metadata-only.docx"
    p.write_text("not a real office document", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="must not be read")

    def _unexpected_extract(_path: Path):
        raise AssertionError("metadata stage must not read document properties")

    monkeypatch.setattr(stage_runner, "extract_doc_meta", _unexpected_extract)

    stats = idx.index_directory(stage="metadata")

    assert stats["error_files"] == 0
    assert idx.state_db.get_entry(str(p))["stage"] == "metadata"


def test_stage_runner_uses_configured_write_batch(tmp_path: Path) -> None:
    for index in range(300):
        (tmp_path / f"file-{index:03d}.txt").write_text("metadata", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.batch_size = 300

    idx.index_directory(stage="metadata")

    assert idx.qdrant.points_count == 300
    assert idx.qdrant.upsert_calls == 1


@pytest.mark.parametrize("code", [sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_BUSY_SNAPSHOT])
def test_temporary_progress_lock_does_not_prevent_next_update(code: int) -> None:
    recorded = []

    def update_stage(processed_files):
        if processed_files == 25:
            exc = sqlite3.OperationalError("locked")
            exc.sqlite_errorcode = code
            raise exc
        recorded.append(processed_files)

    telemetry = SimpleNamespace(update_stage=update_stage)
    for n in (25, 50):
        stage_runner._publish_progress(telemetry, stage_runner.logging.getLogger(__name__), processed_files=n)
    assert recorded == [50]


def test_other_sqlite_errors_propagate_from_progress() -> None:
    def update_stage():
        raise sqlite3.OperationalError("no such table")

    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        stage_runner._publish_progress(SimpleNamespace(update_stage=update_stage), stage_runner.logging.getLogger(__name__))


def test_encoder_batch_is_independent_of_write_batch(tmp_path: Path) -> None:
    for i in range(19):
        (tmp_path / f"part-{i}.txt").write_text("metadata", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.batch_size = 128
    idx.encode_batch_size = 8
    calls = []
    encode = idx.embedder.encode

    def record(texts, **kwargs):
        calls.append((len(texts), kwargs["batch_size"]))
        return encode(texts, **kwargs)

    idx.embedder.encode = record
    idx.index_directory(stage="metadata")

    assert calls == [(8, 8), (8, 8), (3, 8)]
    assert idx.qdrant.points_count == 19
    assert idx.qdrant.upsert_calls == 1


def test_small_stage_upgrades_unchanged_metadata_without_delete(tmp_path: Path) -> None:
    p = tmp_path / "upgrade.txt"
    p.write_text("Содержательный текст документа " * 10, encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.index_directory(stage="metadata")
    metadata_points = idx.qdrant.points_count
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda path: deleted.append(path)

    idx.index_directory(stage="small")

    assert deleted == []
    assert idx.qdrant.points_count == metadata_points + 1
    assert idx.state_db.get_entry(str(p))["stage"] == "content"


def test_forced_extension_reindex_replaces_existing_vectors(tmp_path: Path) -> None:
    path = tmp_path / "replace.txt"
    path.write_text("Содержательный текст документа " * 10, encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.index_directory(stage="metadata")
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda value: deleted.append(value)
    idx.force_replace_extensions = {".txt"}

    idx.index_directory(stage="small")

    assert deleted == [path]
    assert idx.state_db.get_entry(str(path))["stage"] == "content"


def test_forced_extension_reindex_deletes_vectors_when_state_entry_is_missing(tmp_path: Path) -> None:
    path = tmp_path / "recovered.pdf"
    path.write_text("Содержательный текст документа " * 10, encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="Содержательный текст документа " * 10)
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda value: deleted.append(value)
    idx.force_replace_extensions = {".pdf"}

    idx.index_directory(stage="small")

    assert deleted == [path]
    assert idx.state_db.get_entry(str(path))["stage"] == "content"


def test_force_replace_cli_mode_does_not_reset_state() -> None:
    state_db = SimpleNamespace(update_stage_for_extensions=lambda *_args, **_kwargs: pytest.fail("state reset"))
    idx = SimpleNamespace(state_db=state_db, force_replace_extensions=set())

    _configure_forced_replacement(
        idx,
        mark_stage_metadata_for="",
        force_replace_for="xlsx, .XLSM",
        dry_run=False,
    )

    assert idx.force_replace_extensions == {".xlsx", ".xlsm"}


def test_mark_stage_cli_mode_resets_state_and_forces_replacement() -> None:
    calls: list[tuple[set[str], str]] = []
    state_db = SimpleNamespace(
        update_stage_for_extensions=lambda extensions, *, stage: calls.append((extensions, stage)) or 3
    )
    idx = SimpleNamespace(state_db=state_db, force_replace_extensions=set())

    _configure_forced_replacement(
        idx,
        mark_stage_metadata_for=".XLSX,xls",
        force_replace_for="",
        dry_run=False,
    )

    assert calls == [({".xlsx", ".xls"}, "metadata")]
    assert idx.force_replace_extensions == {".xlsx", ".xls"}


def test_stage_scan_skips_file_removed_between_walk_and_stat(tmp_path: Path) -> None:
    vanished = tmp_path / "vanished.txt"
    kept = tmp_path / "kept.txt"
    vanished.write_text("gone", encoding="utf-8")
    kept.write_text("kept", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    original_fingerprint = idx._get_file_fingerprint

    def _fingerprint(path: Path):
        if path == vanished:
            raise FileNotFoundError(path)
        return original_fingerprint(path)

    idx._get_file_fingerprint = _fingerprint

    stats = idx.index_directory(stage="metadata")

    assert stats["total_files"] == 1
    assert idx.state_db.get_entry(str(kept)) is not None


def test_targeted_retry_uses_only_matching_cached_text_without_starting_ocr(tmp_path: Path) -> None:
    path = tmp_path / "scan.jpg"
    path.write_bytes(b"binary")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.skip_ocr = True
    idx._extract_image = lambda _: pytest.fail("unexpected recognition")
    cached = {}
    idx.telemetry = SimpleNamespace(get_ocr_file_result=lambda key, mtime: cached.get((key, mtime)))
    idx.index_directory(stage="large")
    key = str(path)
    mtime = path.stat().st_mtime
    assert idx.state_db.get_entry(key)["status"] == "deferred_ocr"
    idx.only_paths = {key}
    cached[(key, mtime - 60)] = dict(status="ok", extracted_text="old")
    assert idx.index_directory(stage="large")["skipped_files"] == 1
    cached[(key, mtime)] = dict(status="ok", extracted_text="current", requested_engine="rapidocr")
    assert idx.index_directory(stage="large")["skipped_files"] == 1
    cached[(key, mtime)] = dict(status="ok", extracted_text="current")
    idx.only_paths = set()
    assert idx.index_directory(stage="large")["skipped_files"] == 1
    idx.only_paths = {key}
    assert idx.index_directory(stage="large")["updated_files"] == 1
    assert idx.state_db.get_entry(key)["stage"] == "content"


def test_no_ocr_pdf_without_cached_text_is_deferred_and_not_retried_by_quick_pass(tmp_path: Path) -> None:
    p = tmp_path / "scan.pdf"
    p.write_bytes(b"%PDF-1.4\n")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.skip_ocr = True

    first = idx.index_directory(stage="small")
    key = str(p)
    row = idx.state_db.get_entry(key)
    assert row["stage"] == "metadata"
    assert row["indexed_stage"] == "small"
    assert row["status"] == "deferred_ocr"
    assert row["last_error"] == "deferred_ocr"
    assert first["processed_files"] == 1
    assert first["error_files"] == 0

    second = idx.index_directory(stage="small")
    assert second["processed_files"] == 1
    assert second["skipped_files"] == 1
    assert second["error_files"] == 0


def test_read_error_is_marked_error_and_backed_off(tmp_path: Path) -> None:
    p = tmp_path / "broken.docx"
    p.write_text("dummy", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")

    def _raise(_path: Path) -> str:
        raise OSError("locked")

    idx._extract_docx = _raise
    idx._extract_docx_document = _raise

    stats = idx.index_directory(stage="small")

    key = str(p)
    row = idx.state_db.get_entry(key)
    assert row["stage"] == "error"
    assert row["indexed_stage"] == "small"
    assert row["status"] == "error"
    assert row["last_error"] == "locked"
    assert row["next_retry_at"] > time.time()
    assert idx.state_db.failures[key]["last_error"] == "locked"
    assert stats["error_files"] == 1

    stats_retry_wait = idx.index_directory(stage="small")
    assert stats_retry_wait["skipped_files"] == 1


@pytest.mark.parametrize("ext", [".docx", ".xls", ".xlsx", ".xlsm", ".pptx", ".pdf"])
def test_zero_byte_binary_reported_once_and_retried_after_change(tmp_path: Path, ext: str) -> None:
    path = tmp_path / ("missing" + ext)
    path.touch()
    idx = _make_indexer(tmp_path, extracted_text="now readable")
    idx.skip_ocr = True
    idx.index_directory(stage="metadata")
    first = idx.index_directory(stage="small")
    row = idx.state_db.get_entry(str(path))
    assert first["error_files"] == 1
    assert (row["status"], row["last_error"]) == ("unreadable", "zero_bytes")
    assert not idx.state_db.failures
    assert idx.index_directory(stage="large")["skipped_files"] == 1
    path.write_bytes(b"replacement")
    assert idx.index_directory(stage="small")["error_files"] == 0
    assert idx.state_db.get_entry(str(path))["stage"] == "content"


def test_malformed_office_is_not_empty_and_changed_file_bypasses_backoff(tmp_path: Path) -> None:
    from rag_catalog.core.extractors.files import extract_xlsx_document

    path = tmp_path / "report.xlsx"
    path.write_bytes(b"broken")
    idx = _make_indexer(tmp_path, extracted_text="replacement text")
    idx.index_directory(stage="small")
    reader = idx._extract_spreadsheet_document
    idx._extract_spreadsheet_document = extract_xlsx_document
    deleted = []
    idx._delete_file_vectors = deleted.append
    path.write_bytes(b"bad zip")
    stats = idx.index_directory(stage="small")
    assert stats["error_files"] == 1 and stats["points_added"] == 0
    assert not deleted
    row = idx.state_db.get_entry(str(path))
    assert row["status"] == "error" and row["last_error"] == "read_failed: BadZipFile"
    assert idx.index_directory(stage="small")["skipped_files"] == 1
    path.write_bytes(b"fixed")
    idx._extract_spreadsheet_document = reader
    assert idx.index_directory(stage="small")["updated_files"] == 1
    assert not idx.state_db.failures
    assert idx.state_db.get_entry(str(path))["stage"] == "content"


def test_extensionless_cloud_pdf_without_text_is_deferred_and_clears_failed_retry(tmp_path: Path):
    p = tmp_path / "scan"
    p.write_bytes(b"%PDF-1.6")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.qdrant_timeout_sec = 10
    idx.skip_ocr = True
    idx.state_db.record_failed_path("cloud:1", error="timeout")
    idx.process_file(p, state_key="cloud:1", payload_extra={"cloud_file_id": "1"})
    row = idx.state_db.get_entry("cloud:1")
    assert (row["extension"], row["stage"], row["status"]) == (".pdf", "metadata", "deferred_ocr")
    assert not idx.state_db.failures
    assert idx.qdrant.points[0].payload["extension"] == ".pdf"
    assert idx.qdrant.points[0].payload["filename"] == "scan"


def test_unreadable_images_distinguish_decode_from_access_failure(tmp_path, monkeypatch):
    from PIL import Image

    from rag_catalog.core.extractors.files import open_decoded_image

    p = tmp_path / "broken.jpg"
    p.write_bytes(bytes(1024))
    with pytest.raises(UnreadableSourceError, match="unrecognized"):
        open_decoded_image(p)
    with pytest.raises(FileNotFoundError):
        open_decoded_image(tmp_path / "missing.jpg")
    closed = []

    def broken():
        raise OSError("broken data stream when reading image file")

    monkeypatch.setattr(Image, "open", lambda _: SimpleNamespace(load=broken, close=lambda: closed.append(True)))
    with pytest.raises(UnreadableSourceError, match="broken image"):
        open_decoded_image(p)
    assert closed == [True]

    def denied(_):
        raise PermissionError("locked")

    monkeypatch.setattr(Image, "open", denied)
    with pytest.raises(PermissionError):
        open_decoded_image(p)


def test_single_file_read_error_does_not_replace_points(tmp_path: Path) -> None:
    path = tmp_path / "report.docx"
    path.write_bytes(b"broken")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx._extract_docx_document = lambda _: ExtractedDocument.failed_read(PermissionError("private"))
    with pytest.raises(RuntimeError, match="read_failed: PermissionError"):
        idx.process_file(path)
    assert idx.state_db.get_entry(str(path))["last_error"] == "read_failed: PermissionError"
    assert idx.point_count == 0


def test_unreadable_source_is_terminal_empty_without_retry(tmp_path: Path, caplog) -> None:
    p = tmp_path / "broken.jpg"
    p.write_bytes(b"not an image")
    idx = _make_indexer(tmp_path, extracted_text="")

    def _raise(_path: Path) -> str:
        raise UnreadableSourceError("unreadable image source")

    idx._extract_image = _raise

    first = idx.index_directory(stage="large")
    row = idx.state_db.get_entry(str(p))

    assert row["stage"] == "empty"
    assert row["indexed_stage"] == "large"
    assert row["status"] == "unreadable"
    assert row["last_error"] == "unreadable image source"
    assert row["next_retry_at"] == 0
    assert str(p) not in idx.state_db.failures
    assert first["error_files"] == 0
    assert "без автоматического повтора" in caplog.text
    assert "будет повторная попытка" not in caplog.text

    second = idx.index_directory(stage="large")
    assert second["skipped_files"] == 1
    assert second["error_files"] == 0


def test_small_stage_file_with_content_becomes_content(tmp_path: Path) -> None:
    p = tmp_path / "b.docx"
    p.write_text("dummy", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="hello world")
    idx.index_directory(stage="small")
    key = str(p)
    row = idx.state_db.get_entry(key)
    assert row["stage"] == "content"
    assert row["indexed_stage"] == "small"
    assert row["status"] == "ok"


def test_successful_indexing_clears_stale_failed_path_after_state_was_reset(tmp_path: Path) -> None:
    p = tmp_path / "recovered.docx"
    p.write_text("dummy", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="recovered content")
    fingerprint, _mtime = idx._get_file_fingerprint(p)
    idx.state_db.record_failed_path(str(p), fingerprint=fingerprint, error="old timeout")

    idx.index_directory(stage="small")

    assert str(p) not in idx.state_db.failures
    assert idx.state_db.get_entry(str(p))["status"] == "ok"


def test_small_stage_truncates_all_files_and_large_appends_remainder(tmp_path: Path) -> None:
    p = tmp_path / "long.docx"
    p.write_text("dummy", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text=" ".join(["word"] * 500))
    idx.max_chunks_per_file = 1
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda path: deleted.append(path)

    idx.index_directory(stage="small")

    key = str(p)
    quick = idx.state_db.get_entry(key)
    assert quick["stage"] == "partial"
    assert quick["indexed_stage"] == "small"
    assert quick["indexed_chunks"] == 1
    assert quick["total_chunks"] > quick["indexed_chunks"]
    quick_points = len(idx.qdrant.points)

    idx.index_directory(stage="large")

    full = idx.state_db.get_entry(key)
    assert full["stage"] == "content"
    assert full["indexed_stage"] == "large"
    assert full["indexed_chunks"] == full["total_chunks"]
    assert deleted == []
    assert len(idx.qdrant.points) > quick_points


def test_nightly_continues_in_bounded_batches_without_deleting_prefix(tmp_path, monkeypatch):
    from rag_catalog.core import nightly_index

    p = tmp_path / "long.docx"
    p.write_bytes(b"source")
    idx = _make_indexer(tmp_path, extracted_text=" ".join(["word"] * 950))
    idx.max_chunks_per_file = 5
    idx.min_chunk_chars = 20
    idx.nightly = idx.skip_ocr = True
    idx._delete_file_vectors = lambda _: pytest.fail("unexpected deletion")
    idx._cleanup_deleted_files = lambda _: pytest.fail("unexpected cleanup")
    idx.qdrant.retrieve = lambda **kwargs: [pt for pt in idx.qdrant.points if pt.id in kwargs["ids"]]
    monkeypatch.setattr(nightly_index, "check_resources", lambda _: 8192)
    monkeypatch.setattr(nightly_index, "tail_stop_reason", lambda *_: "")
    monkeypatch.setattr(nightly_index, "TAIL_PER_FILE", 2)
    phases = list(nightly_index.PHASES)
    with monkeypatch.context() as m:
        m.setattr(nightly_index, "tail_stop_reason", lambda *_: "window closed")
        idx.index_all_stages(phases)
    assert idx.state_db.get_entry(str(p))["indexed_chunks"] == 5
    idx.index_all_stages(phases)
    row = idx.state_db.get_entry(str(p))
    assert row["stage"] == "partial" and row["indexed_chunks"] == 7
    assert idx.read_workers == 1
    before = len(idx.qdrant.points)
    with monkeypatch.context() as m:
        m.setattr(nightly_index, "tail_stop_reason", lambda *_: "low RAM")
        idx.index_all_stages(phases)
        assert idx._tail_note == "low RAM"
        assert len(idx.qdrant.points) == before
    with monkeypatch.context() as m:
        m.setattr(idx.qdrant, "retrieve", lambda **kwargs: [])
        assert idx.index_all_stages(phases)["error_files"] == 1
        assert idx.state_db.get_entry(str(p)) == row
        assert len(idx.qdrant.points) == before
    monkeypatch.setattr(nightly_index, "TAIL_POINTS", 1)
    assert idx.index_all_stages(phases)["points_added"] == 1
    monkeypatch.setattr(nightly_index, "TAIL_POINTS", 100)
    monkeypatch.setattr(nightly_index, "TAIL_PER_FILE", 100)
    idx.index_all_stages(phases)
    final = idx.state_db.get_entry(str(p))
    assert final["stage"] == "content"
    assert len(idx.qdrant.points) == len({pt.id for pt in idx.qdrant.points}) == final["total_chunks"] + 1


def test_large_empty_extraction_preserves_partial_state_for_retry(tmp_path: Path) -> None:
    p = tmp_path / "unstable.docx"
    p.write_text("dummy", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text=" ".join(["word"] * 500))
    idx.max_chunks_per_file = 1
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda path: deleted.append(path)

    idx.index_directory(stage="small")
    key = str(p)
    quick = idx.state_db.get_entry(key)
    quick_points = len(idx.qdrant.points)
    idx._extract_docx = lambda _path: ""
    idx._extract_docx_document = lambda _path: document_from_legacy_text("")

    stats = idx.index_directory(stage="large")

    failed = idx.state_db.get_entry(key)
    assert failed["stage"] == "partial"
    assert failed["status"] == "error"
    assert failed["last_error"] == "empty_full_extraction_after_partial"
    assert failed["indexed_chunks"] == quick["indexed_chunks"]
    assert failed["total_chunks"] == quick["total_chunks"]
    assert failed["next_retry_at"] > time.time()
    assert stats["error_files"] == 1
    assert deleted == []
    assert len(idx.qdrant.points) == quick_points


def test_small_stage_defers_large_pdf_to_large_stage(tmp_path: Path) -> None:
    small = tmp_path / "small.txt"
    large = tmp_path / "large.pdf"
    small.write_text("small content", encoding="utf-8")
    large.write_bytes(b"x" * (3 * 1_048_576))
    idx = _make_indexer(tmp_path, extracted_text="large pdf content")
    idx.small_pdf_mb = 2.0

    small_stats = idx.index_directory(stage="small")

    assert small_stats["total_files"] == 1
    assert idx.state_db.get_entry(str(small)) is not None
    assert idx.state_db.get_entry(str(large)) is None

    idx.index_directory(stage="large")

    assert idx.state_db.get_entry(str(large))["stage"] == "content"


def test_text_and_csv_files_are_indexed_as_content(tmp_path: Path) -> None:
    txt = tmp_path / "note.txt"
    csv = tmp_path / "table.csv"
    txt.write_text("plain text document", encoding="utf-8")
    csv.write_text("name;value\nalpha;42\n", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")

    idx.index_directory(stage="small")

    assert idx.state_db.get_entry(str(txt))["stage"] == "content"
    assert idx.state_db.get_entry(str(csv))["stage"] == "content"


def test_rtf_pptx_and_doc_files_are_supported(tmp_path: Path) -> None:
    rtf = tmp_path / "note.rtf"
    pptx = tmp_path / "slides.pptx"
    doc = tmp_path / "legacy.doc"
    rtf.write_text("dummy", encoding="utf-8")
    pptx.write_bytes(b"dummy")
    doc.write_bytes(b"dummy")
    idx = _make_indexer(tmp_path, extracted_text="extracted content")

    idx.index_directory(stage="small")

    assert idx.state_db.get_entry(str(rtf))["stage"] == "content"
    assert idx.state_db.get_entry(str(pptx))["stage"] == "content"
    assert idx.state_db.get_entry(str(doc))["stage"] == "content"


def test_zip_members_are_indexed_with_logical_archive_paths(tmp_path: Path) -> None:
    archive = tmp_path / "docs.zip"
    with ZipFile(archive, "w", ZIP_DEFLATED) as zf:
        zf.writestr("folder/readme.txt", "zip text")
    idx = _make_indexer(tmp_path, extracted_text="")

    idx.index_directory(stage="small")

    state_key = f"{archive}::folder/readme.txt"
    assert idx.state_db.get_entry(state_key)["stage"] == "content"
    payloads = [point.payload for point in idx.qdrant.points]
    assert any(payload.get("path") == "docs.zip/folder/readme.txt" for payload in payloads)
    assert any(payload.get("archive_member") == "folder/readme.txt" for payload in payloads)


@pytest.mark.parametrize("cached", [False, True])
def test_archive_pdf_text_and_properties_use_one_open(tmp_path, monkeypatch, cached):
    with ZipFile(tmp_path / "scans.zip", "w", ZIP_DEFLATED) as zf:
        zf.writestr("folder/scan.pdf", b"%PDF-1.7")
    idx = _make_indexer(tmp_path, extracted_text="")
    del idx._extract_pdf_document  # use the real structured extractor
    idx.skip_ocr = True
    idx._cached_ocr_text = lambda _: "cached text"
    opened = []

    class Doc:
        metadata = {"author": "Writer", "creationDate": "D:20260119", "subject": "unused"}

        def __iter__(self):
            return iter([SimpleNamespace(get_text=lambda: "" if cached else "text layer")])

    def open_doc(path):
        opened.append(path)
        return nullcontext(Doc())

    monkeypatch.setitem(sys.modules, "fitz", SimpleNamespace(open=open_doc))
    stats = idx.index_directory(stage="small")

    assert stats["error_files"] == 0
    assert len(opened) == 1
    assert idx.qdrant.points
    for point in idx.qdrant.points:
        assert point.payload["doc_author"] == "Writer"
        assert point.payload["doc_created"] == "2026-01-19"
        assert "subject" not in point.payload


def test_archive_reader_exposes_logical_identity_to_ocr(tmp_path: Path) -> None:
    archive = tmp_path / "scans.zip"
    with ZipFile(archive, "w", ZIP_DEFLATED) as zf:
        zf.writestr("folder/scan.pdf", b"%PDF-1.7")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx._ocr_context = threading.local()
    observed: list[tuple[str, float, bool]] = []

    def extract_pdf(path: Path) -> ExtractedDocument:
        observed.append(
            (
                idx._ocr_context.logical_path,
                idx._ocr_context.logical_mtime,
                path.exists(),
            )
        )
        return document_from_legacy_text("scanned archive text")

    idx._extract_pdf_document = extract_pdf

    idx.index_directory(stage="small")

    assert len(observed) == 1
    assert observed[0][0] == f"{archive}::folder/scan.pdf"
    assert observed[0][1] > 0
    assert observed[0][2] is True


def test_zip_members_with_leading_slash_are_read_by_raw_archive_name(tmp_path: Path) -> None:
    archive = tmp_path / "backup.zip"
    with ZipFile(archive, "w", ZIP_DEFLATED) as zf:
        zf.writestr("/folder/readme.txt", "zip text")
    idx = _make_indexer(tmp_path, extracted_text="")

    stats = idx.index_directory(stage="small")

    state_key = f"{archive}::folder/readme.txt"
    row = idx.state_db.get_entry(state_key)
    assert row["stage"] == "content"
    assert stats["error_files"] == 0
    payloads = [point.payload for point in idx.qdrant.points]
    assert any(payload.get("path") == "backup.zip/folder/readme.txt" for payload in payloads)
    assert any(payload.get("archive_member") == "/folder/readme.txt" for payload in payloads)
    assert any(payload.get("archive_member_display") == "folder/readme.txt" for payload in payloads)


def test_tar_gz_members_are_indexed_with_logical_archive_paths(tmp_path: Path) -> None:
    archive = tmp_path / "docs.tar.gz"
    source = tmp_path / "source.txt"
    source.write_text("tar text", encoding="utf-8")
    with tarfile.open(archive, "w:gz") as tf:
        tf.add(source, arcname="folder/readme.txt")
    source.unlink()
    idx = _make_indexer(tmp_path, extracted_text="")

    stats = idx.index_directory(stage="small")

    state_key = f"{archive}::folder/readme.txt"
    row = idx.state_db.get_entry(state_key)
    assert row["stage"] == "content"
    assert stats["error_files"] == 0
    payloads = [point.payload for point in idx.qdrant.points]
    assert any(payload.get("path") == "docs.tar.gz/folder/readme.txt" for payload in payloads)
    assert any(payload.get("archive_member") == "folder/readme.txt" for payload in payloads)


def test_7z_members_are_indexed_with_logical_archive_paths(tmp_path: Path) -> None:
    py7zr = pytest.importorskip("py7zr")
    archive = tmp_path / "docs.7z"
    source = tmp_path / "source.txt"
    source.write_text("seven zip text", encoding="utf-8")
    with py7zr.SevenZipFile(archive, "w") as zf:
        zf.write(source, "folder/readme.txt")
    source.unlink()
    idx = _make_indexer(tmp_path, extracted_text="")

    stats = idx.index_directory(stage="small")

    state_key = f"{archive}::folder/readme.txt"
    row = idx.state_db.get_entry(state_key)
    assert row["stage"] == "content"
    assert stats["error_files"] == 0
    payloads = [point.payload for point in idx.qdrant.points]
    assert any(payload.get("path") == "docs.7z/folder/readme.txt" for payload in payloads)
    assert any(payload.get("archive_member") == "folder/readme.txt" for payload in payloads)


def test_rar_members_are_indexed_through_7z_fallback(monkeypatch, tmp_path: Path) -> None:
    archive = tmp_path / "docs.rar"
    archive.write_bytes(b"fake rar payload")
    idx = _make_indexer(tmp_path, extracted_text="")

    def fake_which(name: str) -> str | None:
        return "C:/Tools/7z.exe" if name == "7z" else None

    def fake_run(cmd, **kwargs):  # noqa: ANN001
        if cmd[1:3] == ["l", "-slt"]:
            stdout = "\n".join(
                [
                    "Listing archive: docs.rar",
                    "----------",
                    "Path = folder/readme.txt",
                    "Size = 8",
                    "Attributes = A",
                    "CRC = 1234ABCD",
                    "",
                ]
            )
            return SimpleNamespace(returncode=0, stdout=stdout, stderr="")
        if cmd[1:4] == ["x", "-so", "-y"]:
            return SimpleNamespace(returncode=0, stdout=b"rar text", stderr=b"")
        raise AssertionError(f"Unexpected command: {cmd}")

    monkeypatch.setattr(stage_runner.shutil, "which", fake_which)
    monkeypatch.setattr(stage_runner.subprocess, "run", fake_run)

    stats = idx.index_directory(stage="small")

    state_key = f"{archive}::folder/readme.txt"
    row = idx.state_db.get_entry(state_key)
    assert row["stage"] == "content"
    assert stats["error_files"] == 0
    payloads = [point.payload for point in idx.qdrant.points]
    assert any(payload.get("path") == "docs.rar/folder/readme.txt" for payload in payloads)
    assert any(payload.get("archive_member") == "folder/readme.txt" for payload in payloads)


def test_zip_member_cleanup_removes_stale_archive_entries(tmp_path: Path) -> None:
    archive = tmp_path / "docs.zip"
    with ZipFile(archive, "w", ZIP_DEFLATED) as zf:
        zf.writestr("folder/readme.txt", "zip text")
    idx = _make_indexer(tmp_path, extracted_text="")
    stale_key = f"{archive}::old.txt"
    idx.state_db.upsert_many(
        [
            {
                "full_path": stale_key,
                "fingerprint": "old",
                "mtime": 1.0,
                "stage": "content",
                "size_bytes": 1,
                "extension": ".txt",
            }
        ]
    )
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda path: deleted.append(path)

    idx.index_directory(stage="small")

    assert idx.state_db.get_entry(stale_key) is None
    assert deleted == [Path(stale_key)]


@pytest.mark.parametrize("empty_inventory", [False, True])
def test_disk_cleanup_keeps_cloud_entries(tmp_path: Path, empty_inventory: bool) -> None:
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    missing = tmp_path / "removed.pdf"
    cloud_entries = [
        {"full_path": "cloud:scan", "cloud_file_id": "scan"},
        {"full_path": "cloud:legacy"},
        {"full_path": str(tmp_path / "download.pdf"), "cloud_file_id": "download"},
    ]
    idx.state_db.upsert_many([*cloud_entries, {"full_path": str(missing)}])
    deleted: list[Path] = []
    idx._delete_file_vectors = deleted.append

    count = idx._cleanup_deleted_files(
        [] if empty_inventory else [tmp_path / "present.pdf"],
        allow_empty_inventory=empty_inventory,
    )

    assert count == 1
    assert deleted == [missing]
    assert idx.state_db.get_entry(str(missing)) is None
    for entry in cloud_entries:
        assert idx.state_db.get_entry(entry["full_path"]) is not None


def test_lightweight_cleanup_preserves_members_of_existing_archives(tmp_path: Path) -> None:
    archive = tmp_path / "docs.zip"
    archive.write_bytes(b"archive")
    missing_file = tmp_path / "missing.xlsx"
    member_key = f"{archive}::folder/data.xlsx"
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.state_db.upsert_many(
        [
            {
                "full_path": member_key,
                "fingerprint": "archive-member",
                "mtime": 1.0,
                "stage": "content",
                "size_bytes": 10,
                "extension": ".xlsx",
            },
            {
                "full_path": str(missing_file),
                "fingerprint": "missing-file",
                "mtime": 1.0,
                "stage": "content",
                "size_bytes": 10,
                "extension": ".xlsx",
            },
        ]
    )
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda path: deleted.append(path)

    assert idx._deleted_file_candidates(
        [archive],
        preserve_members_of_existing_archives=True,
    ) == [str(missing_file)]
    count = idx._cleanup_deleted_files(
        [archive],
        preserve_members_of_existing_archives=True,
    )

    assert count == 1
    assert deleted == [missing_file]
    assert idx.state_db.get_entry(member_key) is not None
    assert idx.state_db.get_entry(str(missing_file)) is None


def test_lightweight_cleanup_removes_members_of_deleted_archives(tmp_path: Path) -> None:
    missing_archive = tmp_path / "deleted.zip"
    member_key = f"{missing_archive}::folder/data.xlsx"
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.state_db.upsert_many(
        [
            {
                "full_path": member_key,
                "fingerprint": "archive-member",
                "mtime": 1.0,
                "stage": "content",
                "size_bytes": 10,
                "extension": ".xlsx",
            }
        ]
    )
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda path: deleted.append(path)

    assert idx._deleted_file_candidates(
        [],
        preserve_members_of_existing_archives=True,
        allow_empty_inventory=True,
    ) == [member_key]
    count = idx._cleanup_deleted_files(
        [],
        preserve_members_of_existing_archives=True,
        allow_empty_inventory=True,
    )

    assert count == 1
    assert deleted == [Path(member_key)]
    assert idx.state_db.get_entry(member_key) is None


def test_cleanup_rejects_empty_inventory_for_nonempty_state(tmp_path: Path) -> None:
    missing_file = tmp_path / "missing.xlsx"
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.state_db.upsert_many(
        [
            {
                "full_path": str(missing_file),
                "fingerprint": "missing-file",
                "mtime": 1.0,
                "stage": "content",
                "size_bytes": 10,
                "extension": ".xlsx",
            }
        ]
    )
    deleted: list[Path] = []
    idx._delete_file_vectors = lambda path: deleted.append(path)

    with pytest.raises(RuntimeError, match="filesystem inventory пуст"):
        idx._cleanup_deleted_files([])

    assert deleted == []
    assert idx.state_db.get_entry(str(missing_file)) is not None


def test_dry_run_reports_work_without_writing_points_or_state(tmp_path: Path) -> None:
    doc = tmp_path / "new.txt"
    doc.write_text("new content", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.dry_run = True

    stats = idx.index_directory(stage="small")

    assert stats["dry_run_files"] == 1
    assert stats["processed_files"] == 1
    assert idx.qdrant.points == []
    assert idx.state_db.get_entry(str(doc)) is None


def test_duplicate_content_is_marked_in_payload(tmp_path: Path) -> None:
    first = tmp_path / "a.txt"
    second = tmp_path / "b.txt"
    first.write_text("same text", encoding="utf-8")
    second.write_text("same text", encoding="utf-8")
    now = time.time()
    os.utime(first, (now, now))
    os.utime(second, (now - 10, now - 10))
    idx = _make_indexer(tmp_path, extracted_text="")

    idx.index_directory(stage="small")

    payloads = [point.payload for point in idx.qdrant.points if point.payload.get("filename") == "b.txt"]
    assert any(payload.get("is_duplicate") is True for payload in payloads)
    assert idx.state_db.get_entry(str(second))["content_hash"] == idx.state_db.get_entry(str(first))["content_hash"]


def test_payload_schema_version_is_written_to_payloads(tmp_path: Path) -> None:
    doc = tmp_path / "versioned.txt"
    doc.write_text("versioned text", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")

    idx.index_directory(stage="small")

    assert idx.qdrant.points
    assert {point.payload.get("payload_schema_version") for point in idx.qdrant.points} == {PAYLOAD_SCHEMA_VERSION}


def test_payload_schema_change_marks_existing_state_for_reindex(tmp_path: Path) -> None:
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.recreate = False
    idx.payload_schema_version = PAYLOAD_SCHEMA_VERSION
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.state_db.upsert_many(
        [
            {
                "full_path": "a.txt",
                "fingerprint": "1",
                "mtime": 1.0,
                "stage": "content",
                "indexed_stage": "small",
                "status": "ok",
                "size_bytes": 1,
                "extension": ".txt",
            }
        ]
    )
    idx.state_db.set_config_many({"payload_schema_version": str(PAYLOAD_SCHEMA_VERSION - 1)})

    changed = idx._ensure_payload_schema_version()

    row = idx.state_db.get_entry("a.txt")
    assert changed == 1
    assert row["stage"] == "metadata"
    assert idx.state_db.get_config()["payload_schema_version"] == str(PAYLOAD_SCHEMA_VERSION)


def test_quality_report_summarizes_state_and_duplicates(tmp_path: Path) -> None:
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.telemetry = TelemetryDB(str(tmp_path / "telemetry.db"))
    idx.state_db.upsert_many(
        [
            {"full_path": "a.txt", "fingerprint": "1", "mtime": 1.0, "stage": "content", "size_bytes": 1, "extension": ".txt", "content_hash": "same"},
            {"full_path": "b.txt", "fingerprint": "2", "mtime": 2.0, "stage": "content", "size_bytes": 1, "extension": ".txt", "content_hash": "same"},
            {"full_path": "c.pdf", "fingerprint": "3", "mtime": 3.0, "stage": "error", "size_bytes": 1, "extension": ".pdf"},
        ]
    )
    idx.state_db.record_failed_path("c.pdf", error="locked")

    report = idx.quality_report()

    assert report["total_files"] == 3
    assert report["content_coverage_pct"] == 66.67
    assert report["error_files"] == 1
    assert report["status_distribution"]["error"] == 1
    assert report["indexed_stage_distribution"]["content"] == 2
    assert report["failed_paths"] == 1
    assert report["duplicate_groups"] == 1


def test_process_index_queue_once_completes_existing_file(tmp_path: Path) -> None:
    doc = tmp_path / "queued.txt"
    doc.write_text("queued", encoding="utf-8")
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.read_workers = 1
    idx._is_excluded_path = lambda _p: False
    seen: list[Path] = []
    idx.process_file = lambda path: seen.append(path)

    task = idx.state_db.enqueue_index_task(str(doc), stage="small", reason="watch")
    stats = idx.process_index_queue_once(limit=1)

    assert stats["leased"] == 1
    assert stats["completed"] == 1
    assert seen == [doc]
    assert idx.state_db.queue_stats() == {}
    assert idx.state_db.complete_index_task(int(task["id"])) == 0


def test_process_index_queue_once_deletes_missing_file(tmp_path: Path) -> None:
    missing = tmp_path / "missing.txt"
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.read_workers = 1
    idx._delete_file_vectors = lambda _p: None
    idx._is_excluded_path = lambda _p: False

    idx.state_db.upsert_many(
        [{"full_path": str(missing), "fingerprint": "1", "mtime": 1.0, "stage": "content", "size_bytes": 1, "extension": ".txt"}]
    )
    idx.state_db.enqueue_index_task(str(missing), stage="small", reason="deleted")

    stats = idx.process_index_queue_once(limit=1)

    assert stats["missing"] == 1
    assert idx.state_db.get_entry(str(missing)) is None
    assert idx.state_db.queue_stats() == {}


def test_drain_index_queue_processes_bounded_batches(tmp_path: Path) -> None:
    docs = []
    for name in ("a.txt", "b.txt", "c.txt"):
        doc = tmp_path / name
        doc.write_text(name, encoding="utf-8")
        docs.append(doc)
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.read_workers = 1
    idx._is_excluded_path = lambda _p: False
    seen: list[Path] = []
    idx.process_file = lambda path: seen.append(path)
    for doc in docs:
        idx.state_db.enqueue_index_task(str(doc), stage="small", reason="watch")

    stats = idx.drain_index_queue(limit=1, max_batches=2)

    assert stats["leased"] == 2
    assert len(seen) == 2
    assert idx.state_db.queue_stats() == {"pending": 1}


def test_exclude_patterns_skip_matching_files(tmp_path: Path) -> None:
    keep = tmp_path / "keep.txt"
    ignored_dir = tmp_path / "node_modules"
    ignored_dir.mkdir()
    ignored = ignored_dir / "skip.txt"
    keep.write_text("keep me", encoding="utf-8")
    ignored.write_text("skip me", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.exclude_patterns = ["**/node_modules/**"]

    idx.index_directory(stage="small")

    assert idx.state_db.get_entry(str(keep)) is not None
    assert idx.state_db.get_entry(str(ignored)) is None


def test_stage_runner_prioritizes_newer_files(tmp_path: Path) -> None:
    older = tmp_path / "older.txt"
    newer = tmp_path / "newer.txt"
    older.write_text("older", encoding="utf-8")
    newer.write_text("newer", encoding="utf-8")
    old_ts = time.time() - 3600
    new_ts = time.time()
    os.utime(older, (old_ts, old_ts))
    os.utime(newer, (new_ts, new_ts))
    idx = _make_indexer(tmp_path, extracted_text="")
    seen: list[str] = []

    def _track_text(path: Path) -> str:
        seen.append(path.name)
        return path.read_text(encoding="utf-8")

    idx._extract_text = _track_text

    idx.index_directory(stage="small")

    assert seen[:2] == ["newer.txt", "older.txt"]


def test_indexer_init_fails_after_catalog_wait_attempts(tmp_path: Path) -> None:
    missing = tmp_path / "missing"

    with pytest.raises(RuntimeError, match="Папка каталога недоступна"):
        RAGIndexer(
            catalog_path=str(missing),
            qdrant_db_path=str(tmp_path / "qdrant"),
            embedding_model="unused",
            collection_name="catalog",
            vector_size=3,
            chunk_size=500,
            chunk_overlap=100,
            batch_size=100,
            catalog_wait_attempts=0,
            catalog_wait_seconds=1,
        )


def test_chunk_text_has_overlap() -> None:
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.chunk_size = 5
    idx.chunk_overlap = 2
    out = idx._chunk_text("abcdefghij")
    assert out == ["abcde", "defgh", "ghij"]



def _cleanup_recording_indexer(tmp_path: Path, calls: list) -> RAGIndexer:
    idx = _make_indexer(tmp_path, extracted_text="Содержательный текст документа " * 8)

    def _record(files):
        calls.append([str(item) for item in files])
        return 0

    idx._cleanup_deleted_files = _record
    return idx


def test_only_paths_never_opens_or_cleans_unrelated_archive(tmp_path, monkeypatch):
    kept = tmp_path / "kept.txt"
    kept.write_text("selected document", encoding="utf-8")
    archive = tmp_path / "unrelated.zip"
    with ZipFile(archive, "w") as zf:
        zf.writestr("another.txt", "unrelated document")
    idx = _make_indexer(tmp_path, "selected document")
    idx.only_paths = {str(kept)}
    def forbidden(*args, **kwargs):
        raise AssertionError("unrelated archive must not be opened")
    monkeypatch.setattr(stage_runner, "ZipFile", forbidden)
    monkeypatch.setattr(idx.state_db, "entries_snapshot", forbidden)
    idx.index_directory(stage="large")
    assert idx.state_db.get_entry(str(kept))["status"] == "ok"


def test_empty_selection_fails_closed_before_indexer_creation(tmp_path, monkeypatch):
    from rag_catalog.core import index_rag

    selected = tmp_path / "paths.txt"
    selected.write_text("   # comment\n\n", encoding="utf-8-sig")
    monkeypatch.setattr(sys, "argv", ["index_rag", "--only-paths-file", str(selected), "--skip-config-check"])
    monkeypatch.setattr(index_rag, "RAGIndexer", lambda **_: pytest.fail("unexpected full scan"))
    monkeypatch.setattr(index_rag, "load_config", lambda: {
        "catalog_path": str(tmp_path), "qdrant_db_path": str(tmp_path),
        "collection_name": "test", "embedding_model": "local", "vector_size": 384,
        "chunk_size": 500, "chunk_overlap": 100, "batch_size": 8,
    })
    with pytest.raises(SystemExit) as exc:
        index_rag.main()
    assert exc.value.code == 2


def test_small_only_paths_skips_tree_scan_and_keeps_inventory_filters(tmp_path, monkeypatch):
    folder = tmp_path / "Документы"
    folder.mkdir()
    files = [folder / name for name in ("Keep.txt", "~$temp.txt", "skip.txt", "file.unsupported")]
    for path in files:
        path.write_text("selected document", encoding="utf-8")
    idx = _make_indexer(tmp_path, "")
    idx.only_paths = {path.as_posix() for path in files} | {str(files[0])}
    idx._is_excluded_path = lambda path: path.name == "skip.txt"
    monkeypatch.setattr(Path, "rglob", lambda *_: pytest.fail("unexpected catalog scan"))
    stats = idx.index_directory(stage="large")
    assert stats["total_files"] == 1
    assert set(idx.state_db.entries) == {str(files[0])}


def test_direct_inventory_falls_back_for_ambiguous_or_large_selections(tmp_path, monkeypatch):
    kept = tmp_path / "kept.txt"
    kept.touch()
    archive = tmp_path / "archive.zip"
    archive.touch()
    direct = stage_runner._direct_inventory_paths
    assert direct(tmp_path, set()) is None
    assert direct(tmp_path, {str(kept), str(tmp_path / "missing.txt")}) is None
    assert direct(tmp_path, {str(archive)}) is None
    assert direct(tmp_path, {f"{archive}::docs/member.txt", f"{archive}::other.txt"}) == [archive]
    for member in ("", "../outside", "/absolute", "sub//file", "other.zip::file"):
        assert direct(tmp_path, {f"{archive}::{member}"}) is None
    assert direct(tmp_path, {"kept.txt"}) is None
    assert direct(tmp_path, {str(tmp_path.parent / "other.txt")}) is None
    assert direct(tmp_path, {str(tmp_path / ".." / tmp_path.name / kept.name)}) is None
    monkeypatch.setattr(Path, "resolve", lambda path, **_: path)
    batch = {str(tmp_path / f"{number}.txt") for number in range(128)}
    assert len(direct(tmp_path, batch)) == 128
    assert direct(tmp_path, batch | {str(kept)}) is None
    monkeypatch.setattr(Path, "resolve", lambda path, **_: tmp_path.parent / "target.txt" if path == kept else path)
    assert direct(tmp_path, {str(kept)}) is None


@pytest.mark.skipif(os.name != "nt", reason="Windows path syntax")
def test_direct_inventory_rejects_windows_aliases_before_file_access(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "resolve", lambda *_args, **_kwargs: pytest.fail("unexpected I/O"))
    for name in ("file.txt:ads", "NUL.txt", "name.txt.", "dir /x.txt", "wild*.txt"):
        assert stage_runner._direct_inventory_paths(tmp_path, {str(tmp_path / name), str(tmp_path / "ok.txt")}) is None
    for root in (Path(r"\\server\share"), Path(r"\\?\C:\catalog"), Path(r"C:catalog")):
        assert stage_runner._direct_inventory_paths(root, {str(root / "file.txt")}) is None


@pytest.mark.skipif(os.name != "nt", reason="Windows virtual drive")
def test_virtual_drive_inventory_checks_exact_names_and_reparse_points(monkeypatch):
    root = Path("X:/")
    catalog = root / "Parent" / "Catalog"
    folder = catalog / "Folder"
    files = [folder / "A.txt", folder / "B.txt"]
    requested = {str(path) for path in files}
    scans = []
    directory = SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=16, st_reparse_tag=0)
    regular = SimpleNamespace(st_mode=stat.S_IFREG, st_file_attributes=8224, st_reparse_tag=0)
    children = {root: ["Parent"], catalog.parent: ["Catalog"], catalog: ["Folder"], folder: ["A.txt", "B.txt"]}
    overrides = {}

    def resolve(path, *, strict):
        assert path == catalog and strict
        error = OSError()
        error.winerror = 1005
        raise error

    def scandir(parent):
        scans.append(parent)
        def entry(name):
            def read_stat(*, follow_symlinks):
                assert not follow_symlinks
                return overrides.get(parent / name, regular if parent == folder else directory)
            return SimpleNamespace(name=name, stat=read_stat)
        return nullcontext([entry(name) for name in children[parent]])

    def inventory():
        scans.clear()
        return stage_runner._direct_inventory_paths(catalog, requested)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "resolve", resolve)
        patch.setattr(Path, "lstat", lambda path: overrides.get(path, directory))
        patch.setattr(os, "scandir", scandir)
        assert inventory() == files
        assert scans == [root, catalog.parent, catalog, folder]
        for path in (root, catalog.parent, catalog, folder, files[0]):
            overrides[path] = SimpleNamespace(st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
            assert inventory() is None
            assert path not in scans
            overrides.clear()
        overrides[files[1]] = SimpleNamespace(st_file_attributes=8224, st_reparse_tag=1)
        assert inventory() is None
        overrides.clear()
        for names in (["A.txt"], ["a.txt", "B.txt"], ["A.txt", "B.txt", "a.txt"]):
            children[folder] = names
            assert inventory() is None


@pytest.mark.skipif(os.name != "nt", reason="Windows virtual drive")
def test_virtual_drive_fallback_only_for_1005_at_catalog(monkeypatch):
    catalog = Path("X:/Catalog")
    file = catalog / "A.txt"
    monkeypatch.setattr(stage_runner, "_verify_virtual_drive_paths", lambda _: pytest.fail("unexpected fallback"))
    for failed_path, code in ((catalog, 5), (file, 1005)):
        def resolve(path, *, strict):
            if path == failed_path:
                error = OSError()
                error.winerror = code
                raise error
            return path
        monkeypatch.setattr(Path, "resolve", resolve)
        assert stage_runner._direct_inventory_paths(catalog, {str(file)}) is None


def test_metadata_stage_skips_phantom_cleanup_when_only_paths_active(tmp_path: Path) -> None:
    """--only-paths-file усекает inventory: cleanup стёр бы весь остальной индекс."""
    kept = tmp_path / "kept.txt"
    kept.write_text("нужный файл", encoding="utf-8")
    other = tmp_path / "other.txt"
    other.write_text("посторонний файл", encoding="utf-8")

    calls: list = []
    idx = _cleanup_recording_indexer(tmp_path, calls)
    idx.only_paths = {str(kept)}

    idx.index_directory(stage="metadata")

    assert calls == []


def test_metadata_stage_cleans_phantoms_with_full_inventory(tmp_path: Path) -> None:
    kept = tmp_path / "kept.txt"
    kept.write_text("нужный файл", encoding="utf-8")
    other = tmp_path / "other.txt"
    other.write_text("посторонний файл", encoding="utf-8")

    calls: list = []
    idx = _cleanup_recording_indexer(tmp_path, calls)

    idx.index_directory(stage="metadata")

    assert len(calls) == 1
    assert set(calls[0]) == {str(kept), str(other)}


def test_nightly_metadata_does_not_prune_missing_paths(tmp_path: Path) -> None:
    (tmp_path / "available.txt").write_text("test", encoding="utf-8")
    calls: list = []
    idx = _cleanup_recording_indexer(tmp_path, calls)
    idx.nightly = True
    idx.index_directory(stage="metadata")
    assert not calls


# ── Qdrant: обрыв соединения не роняет прогон ─────────────────────────────────


class _ResetQdrant(_FakeQdrant):
    """upsert бросает ResponseHandlingException (WinError 10054) первые `failures` раз."""

    def __init__(self, failures: int) -> None:
        super().__init__()
        self.failures = failures

    def upsert(self, collection_name, points, **kwargs):
        if self.failures > 0:
            self.failures -= 1
            import httpx  # noqa: PLC0415
            from qdrant_client.http.exceptions import ResponseHandlingException  # noqa: PLC0415

            raise ResponseHandlingException(
                httpx.ReadError("[WinError 10054] Удаленный хост принудительно разорвал существующее подключение")
            )
        super().upsert(collection_name, points)


@pytest.fixture
def no_qdrant_sleep(monkeypatch) -> list[float]:
    from rag_catalog.core.indexing import qdrant_writer

    delays: list[float] = []
    monkeypatch.setattr(qdrant_writer.time, "sleep", lambda delay: delays.append(delay))
    return delays


def test_stage_survives_transient_qdrant_reset(tmp_path: Path, no_qdrant_sleep) -> None:
    doc = tmp_path / "flaky.txt"
    doc.write_text("content that must reach qdrant", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.qdrant = _ResetQdrant(failures=2)

    stats = idx.index_directory(stage="small")

    assert stats["error_files"] == 0
    assert no_qdrant_sleep == [2.0, 4.0]
    assert idx.qdrant.points
    assert idx.state_db.get_entry(str(doc))["status"] == "ok"


def test_stage_marks_batch_files_error_and_continues_when_qdrant_is_gone(tmp_path: Path, no_qdrant_sleep) -> None:
    doc = tmp_path / "lost.txt"
    doc.write_text("content lost in the reset", encoding="utf-8")
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.qdrant = _ResetQdrant(failures=10 ** 6)

    stats = idx.index_directory(stage="small")  # не бросает

    assert stats["error_files"] == 1
    assert len(no_qdrant_sleep) == 5  # 2, 4, 8, 16, 32
    assert idx.qdrant.points == []
    row = idx.state_db.get_entry(str(doc))
    assert row["stage"] == "error"
    assert row["status"] == "error"
    assert row["last_error"].startswith("qdrant_upsert_failed")
    assert row["next_retry_at"] > time.time()
    assert str(doc) in idx.state_db.failures

    # Qdrant вернулся — файл переиндексируется на следующем прогоне после backoff.
    idx.state_db.failures[str(doc)]["next_retry_at"] = 0.0
    idx.qdrant = _ResetQdrant(failures=0)
    second = idx.index_directory(stage="small")
    assert second["error_files"] == 0
    assert idx.state_db.get_entry(str(doc))["status"] == "ok"
    assert idx.qdrant.points


def test_stage_aborts_after_consecutive_qdrant_flush_failures(tmp_path: Path, no_qdrant_sleep) -> None:
    from rag_catalog.core.indexing import stage_runner as runner_module

    # Каждый файл даёт > WRITE_BATCH (64) точек → flush после каждого файла.
    for name in ("a", "b", "c", "d"):
        (tmp_path / f"{name}.txt").write_text(
            " ".join(f"документ {name} строка {i} содержательный текст" for i in range(900)), encoding="utf-8"
        )
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.batch_size = 64  # WRITE_BATCH = 64
    idx.qdrant = _ResetQdrant(failures=10 ** 6)

    with pytest.raises(RuntimeError, match="Qdrant недоступен"):
        idx.index_directory(stage="small")

    failed = [row for row in idx.state_db.entries.values() if row.get("status") == "error"]
    assert len(failed) == runner_module.QDRANT_CONSECUTIVE_FLUSH_FAILURES_ABORT
    assert all(row["last_error"].startswith("qdrant_upsert_failed") for row in failed)
