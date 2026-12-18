from __future__ import annotations

import threading
import types
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from index_rag import RAGIndexer
from rag_catalog.core.extractors import extract_pdf_document
from rag_catalog.core.extractors.files import extract_doc_meta, extract_pdf
from rag_catalog.core.ocr_pdfs import _estimate_ocr_work


def test_parallel_readers_keep_all_native_pdf_calls_on_one_thread(monkeypatch, tmp_path):
    native_threads = set()
    start = threading.Barrier(2, timeout=5)

    class Doc:
        def __init__(self, path):
            native_threads.add(threading.get_ident())
            self.name = Path(path).stem
            self.metadata = {"author": self.name}
            self.page_count = 3

        def __enter__(self):
            return self

        def __exit__(self, *_):
            native_threads.add(threading.get_ident())

        def __iter__(self):
            native_threads.add(threading.get_ident())
            return iter(types.SimpleNamespace(get_text=lambda value=t: value)
                        for t in (self.name, " ", "last"))

    monkeypatch.setitem(__import__("sys").modules, "fitz", types.SimpleNamespace(open=Doc))

    def read(name):
        path = tmp_path / f"{name}.pdf"
        start.wait()
        doc = extract_pdf_document(path, skip_ocr=True)
        assert [(b.page, b.text) for b in doc.blocks] == [(1, name), (3, "last")]
        assert extract_pdf(path, skip_ocr=True) == f"Страница: 1\n{name}\nСтраница: 3\nlast"
        assert extract_doc_meta(path)["doc_author"] == name
        assert _estimate_ocr_work(str(path))[0] == 3
        return threading.get_ident()

    with ThreadPoolExecutor(max_workers=2) as pool:
        callers = set(pool.map(read, ["first", "second"]))
    assert len(callers) == 2
    assert len(native_threads) == 1
    assert native_threads.isdisjoint(callers)


def test_empty_pdf_releases_reader_before_ocr_callback(monkeypatch, tmp_path):
    from contextlib import nullcontext

    monkeypatch.setitem(__import__("sys").modules, "fitz", types.SimpleNamespace(open=lambda _: nullcontext([])))
    gate = threading.Barrier(2, timeout=5)
    identity = threading.local()

    def callback(_):
        gate.wait()
        return identity.member

    def read(member):
        identity.member = member
        return extract_pdf(tmp_path / "empty.pdf", ocr=callback)

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(read, ["one", "two"])) == ["one", "two"]


def test_extract_pdf_returns_empty_on_fitz_runtime_error(monkeypatch, tmp_path):
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.skip_ocr = True
    idx._ocr_pdf = lambda _p: "never"

    fake_fitz = types.SimpleNamespace(open=lambda _p: (_ for _ in ()).throw(RuntimeError("fitz boom")))
    monkeypatch.setitem(__import__("sys").modules, "fitz", fake_fitz)

    p = tmp_path / "x.pdf"
    p.write_bytes(b"%PDF-1.7")
    out = idx._extract_pdf(p)
    assert out == ""


def test_extract_pdf_document_returns_page_blocks(monkeypatch, tmp_path):
    class _Page:
        def __init__(self, text):
            self._text = text

        def get_text(self):
            return self._text

    class _Doc:
        def __iter__(self):
            return iter([_Page("page one"), _Page("page two")])

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    fake_fitz = types.SimpleNamespace(open=lambda _p: _Doc())
    monkeypatch.setitem(__import__("sys").modules, "fitz", fake_fitz)

    p = tmp_path / "x.pdf"
    p.write_bytes(b"%PDF-1.7")
    doc = extract_pdf_document(p, skip_ocr=True)

    assert [block.page for block in doc.blocks] == [1, 2]
    assert [block.text for block in doc.blocks] == ["page one", "page two"]


def test_ocr_pdf_records_backend_failure(monkeypatch, tmp_path):
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.telemetry = MagicMock()
    idx.telemetry.get_ocr_file_result.return_value = None
    idx.ocr_tesseract_cmd = ""
    idx.ocr_poppler_bin = ""
    idx._use_rapid_ocr = True
    path = tmp_path / "broken.pdf"
    path.write_bytes(b"%PDF-1.7")

    def fail_ocr(*_args, **_kwargs):
        raise RuntimeError("backend unavailable")

    monkeypatch.setattr("rag_catalog.core.index_rag.ocr_pdf", fail_ocr)

    with pytest.raises(RuntimeError, match="backend unavailable"):
        idx._ocr_pdf(path)

    saved = idx.telemetry.save_ocr_file_result.call_args
    assert saved.kwargs["status"] == "error"
    assert saved.kwargs["error"] == "backend unavailable"


def test_ocr_pdf_uses_logical_archive_identity(monkeypatch, tmp_path):
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.telemetry = MagicMock()
    idx.telemetry.get_ocr_file_result.return_value = None
    idx._ocr_context = threading.local()
    idx._ocr_context.logical_path = "C:/catalog/docs.zip::scans/invoice.pdf"
    idx._ocr_context.logical_mtime = 1234.5
    path = tmp_path / "invoice.pdf"
    path.write_bytes(b"%PDF-1.7")
    monkeypatch.setattr("rag_catalog.core.index_rag.ocr_pdf", lambda *_args, **_kwargs: "invoice text")

    assert idx._ocr_pdf(path) == "invoice text"

    idx.telemetry.get_ocr_file_result.assert_called_once_with(
        "C:/catalog/docs.zip::scans/invoice.pdf",
        1234.5,
    )
    saved = idx.telemetry.save_ocr_file_result.call_args
    assert saved.args[:2] == ("C:/catalog/docs.zip::scans/invoice.pdf", 1234.5)
    assert saved.kwargs["status"] == "ok"


def test_ocr_pdf_retries_cached_error(monkeypatch, tmp_path):
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.telemetry = MagicMock()
    idx.telemetry.get_ocr_file_result.return_value = {
        "status": "error",
        "extracted_text": "",
    }
    path = tmp_path / "retry.pdf"
    path.write_bytes(b"%PDF-1.7")
    calls = []

    def recover(*_args, **_kwargs):
        calls.append(True)
        return "recovered text"

    monkeypatch.setattr("rag_catalog.core.index_rag.ocr_pdf", recover)

    assert idx._ocr_pdf(path) == "recovered text"
    assert calls == [True]
    assert idx.telemetry.save_ocr_file_result.call_args.kwargs["status"] == "ok"


def test_fail_closed_rapidocr_rejects_tesseract_fallback_cache(monkeypatch, tmp_path):
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.telemetry = MagicMock()
    idx.telemetry.get_ocr_file_result.return_value = {
        "status": "ok",
        "extracted_text": "cpu fallback text",
        "requested_engine": "rapidocr",
        "engine": "tesseract",
        "fallback_used": 1,
    }
    idx.ocr_engine = "rapidocr"
    idx._use_rapid_ocr = True
    idx.ocr_rapid_fallback_enabled = False
    path = tmp_path / "retry-on-gpu.pdf"
    path.write_bytes(b"%PDF-1.7")

    def recognize(*_args, **kwargs):
        kwargs["diagnostics"].update(
            requested_engine="rapidocr",
            engine="rapidocr",
            fallback_used=False,
        )
        return "gpu text"

    monkeypatch.setattr("rag_catalog.core.index_rag.ocr_pdf", recognize)

    assert idx._ocr_pdf(path) == "gpu text"
    saved = idx.telemetry.save_ocr_file_result.call_args.kwargs
    assert saved["engine"] == "rapidocr"
    assert saved["fallback_used"] is False


def test_ocr_pdf_records_actual_engine_and_duration(monkeypatch, tmp_path):
    idx = RAGIndexer.__new__(RAGIndexer)
    idx.telemetry = MagicMock()
    idx.telemetry.get_ocr_file_result.return_value = None
    idx.ocr_engine = "rapidocr"
    idx._use_rapid_ocr = True
    path = tmp_path / "fallback.pdf"
    path.write_bytes(b"%PDF-1.7")

    def recognize(*_args, **kwargs):
        kwargs["diagnostics"].update(
            requested_engine="rapidocr",
            engine="tesseract",
            fallback_used=True,
        )
        return "recognized text"

    monkeypatch.setattr("rag_catalog.core.index_rag.ocr_pdf", recognize)

    assert idx._ocr_pdf(path) == "recognized text"
    saved = idx.telemetry.save_ocr_file_result.call_args.kwargs
    assert saved["requested_engine"] == "rapidocr"
    assert saved["engine"] == "tesseract"
    assert saved["fallback_used"] is True
    assert saved["duration_ms"] >= 0
