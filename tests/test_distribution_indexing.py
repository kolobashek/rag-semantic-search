from __future__ import annotations

import os
from pathlib import Path

import pytest
from test_indexer_stage_logic import _make_indexer

from rag_catalog.core import ocr_pdfs
from rag_catalog.core.index_state_db import IndexStateDB
from rag_catalog.core.indexing import stage_runner
from rag_catalog.core.rag_core import RAGSearcher


def test_search_fallback_skips_distribution_tree_and_old_pdfs(tmp_path: Path, monkeypatch) -> None:
    directory = tmp_path / "Дистрибутивы"
    directory.mkdir()
    pdf = directory / "manual.pdf"
    pdf.touch()
    (tmp_path / "outside.pdf").touch()
    searcher = RAGSearcher.__new__(RAGSearcher)
    searcher.config = {"catalog_path": str(tmp_path)}
    original = Path.exists

    def checked_exists(path):
        assert path != pdf, "search opened a PDF from the distribution folder"
        return original(path)

    monkeypatch.setattr(Path, "exists", checked_exists)
    assert searcher._read_lightweight_file_text(str(pdf)) == ""
    assert [row["filename"] for row in searcher._load_fs_cache_items()] == ["outside.pdf"]


@pytest.mark.parametrize("stage", ["metadata", "small", "content"])
def test_inventory_prunes_only_the_distribution_root(tmp_path: Path, monkeypatch, stage: str) -> None:
    root = tmp_path / "дИсТрИбУтИвЫ"
    bundle = root / "Версии"
    bundle.mkdir(parents=True)
    for name in ("scanner.pdf", "archive.zip", "guide.docx", "photo.png"):
        (bundle / name).touch()
    normal = [tmp_path / "Дистрибутивы-архив" / "work.docx", tmp_path / "Отдел" / "Дистрибутивы" / "plan.docx"]
    for path in normal:
        path.parent.mkdir(parents=True)
        path.touch()
    idx = _make_indexer(tmp_path, extracted_text="Текст обычного документа. " * 10)
    scandir = os.scandir

    def checked_scandir(path):
        if not isinstance(path, int) and Path(path).is_relative_to(root):
            pytest.fail("the inventory entered the distribution tree")
        return scandir(path)

    monkeypatch.setattr(os, "scandir", checked_scandir)
    monkeypatch.setattr(stage_runner, "ZipFile", lambda *_: pytest.fail("archive opened"))
    idx.index_directory(stage=stage)

    assert set(idx.state_db.entries) == {str(path) for path in normal}


def test_targeting_only_distributions_does_not_trigger_full_scan(tmp_path: Path, monkeypatch) -> None:
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.only_paths = {
        str(tmp_path / "Дистрибутивы" / "manual.pdf"),
        str(tmp_path / "Дистрибутивы" / "app.zip") + "::readme.docx",
        "Дистрибутивы/images/scan.png",
    }
    idx._cleanup_deleted_files = lambda *_: pytest.fail("unrelated state cleanup")
    monkeypatch.setattr(stage_runner, "iter_inventory_paths", lambda *_: pytest.fail("unexpected full scan"))
    assert idx.index_directory(stage="content")["processed_files"] == 0


def test_queue_and_direct_indexing_skip_distribution_files(tmp_path: Path) -> None:
    idx = _make_indexer(tmp_path, extracted_text="")
    idx.state_db = IndexStateDB(str(tmp_path / "index_state.db"))
    idx.index_directory = lambda **_: pytest.fail("archive reindex requested")
    idx._get_file_fingerprint = lambda *_: pytest.fail("file read for indexing")
    archive = tmp_path / "Дистрибутивы" / "install.zip"
    archive.parent.mkdir()
    archive.touch()
    idx.state_db.enqueue_index_task(str(archive), stage="content", reason="watch")

    assert idx.process_index_queue_once(limit=1)["completed"] == 1
    assert idx.state_db.queue_stats() == {}
    idx.process_file(archive)
    idx.process_file(tmp_path / "object", logical_path="Дистрибутивы/install.docx")
    idx.process_file(tmp_path / "object", payload_extra={"cloud_path": "Дистрибутивы/manual.pdf"})


@pytest.mark.parametrize("source", ["state", "runtime", "qdrant"])
def test_legacy_ocr_candidate_filtered_before_open(tmp_path: Path, monkeypatch, source: str) -> None:
    cfg = {
        "catalog_path": str(tmp_path),
        "qdrant_db_path": str(tmp_path),
        "collection_name": "catalog",
        "telemetry_db_path": str(tmp_path / "telemetry.db"),
    }
    candidate = str(tmp_path / "Дистрибутивы" / "old.pdf")
    monkeypatch.setattr(ocr_pdfs, "load_config", lambda: cfg)
    monkeypatch.setattr(ocr_pdfs, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(ocr_pdfs.sys, "argv", ["ocr_pdfs.py", "--state", str(tmp_path)])
    for key, finder in [
        ("state", "find_state_db_ocr_candidates"),
        ("runtime", "find_pending_ocr_candidates_from_runtime"),
        ("qdrant", "find_scanned_pdfs"),
    ]:
        monkeypatch.setattr(ocr_pdfs, finder, lambda *a, key=key, **k: [candidate] if source == key else [])
    monkeypatch.setattr(ocr_pdfs, "_estimate_ocr_work", lambda *_: pytest.fail("OCR opened a file"))
    monkeypatch.setattr(ocr_pdfs.subprocess, "run", lambda *a, **k: pytest.fail("OCR worker started"))

    assert ocr_pdfs.main() == 0
    assert not (tmp_path / "runtime").exists()
