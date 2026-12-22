import hashlib

import pytest

from rag_catalog.core.cloud_drive import content_integrity as checks
from rag_catalog.core.cloud_drive.registry import CloudDriveRegistryDB
from rag_catalog.core.cloud_drive.service import CloudDriveService
from rag_catalog.core.cloud_drive.storage import LocalStorageAdapter


def inspect(source, name):
    return checks.check_incoming(source, name, hashlib.sha256(source.read_bytes()).hexdigest())


@pytest.mark.parametrize("filename,data,reason", [
    ("private.JPG", bytes(1024), "suspect:no_data"),
    ("private.jpeg", b"\xff\xd8garbage\xff\xd9", "suspect:image_decode"),
    ("private.pdf", b"%PDF-1.4", "suspect:pdf_boundary"),
    ("private.txt", b"abc", "not_applicable"),
])
def test_diagnostics_do_not_lose_edits_or_log_names(tmp_path, caplog, filename, data, reason):
    service = CloudDriveService(
        registry=CloudDriveRegistryDB(str(tmp_path / "registry.db")),
        storage=LocalStorageAdapter(str(tmp_path / "storage")),
    )
    service.registry.ensure_root_folder(root_name="root", source_path="")
    source = tmp_path / "payload"
    source.write_bytes(data)
    result = service.upload_file(filename=filename, source_path=str(source))
    assert result["content_integrity"] == reason
    assert (tmp_path / "storage" / result["storage_key"]).read_bytes() == data
    assert filename not in caplog.text
    if reason.startswith("suspect"):
        assert "upload_integrity" in caplog.text and reason in caplog.text


def test_bounded_image_checks(tmp_path, monkeypatch):
    image = pytest.importorskip("PIL.Image")
    source = tmp_path / "upload"
    image.new("RGB", (256, 256)).save(source, "JPEG")
    assert inspect(source, "image.jpg") == "ok:image"
    assert inspect(source, "scan.pdf") == "suspect:jpeg_as_pdf"
    source.write_bytes(source.read_bytes()[:-100])
    assert inspect(source, "image.jpg") == "suspect:image_decode"
    assert inspect(source, "scan.pdf") == "suspect:image_decode"
    monkeypatch.setattr(checks, "_MAX_PIXELS", 100)
    assert inspect(source, "image.jpg") == "deferred:pixel_limit"
    assert inspect(source, "scan.pdf") == "deferred:pixel_limit"
    assert checks.check_incoming(source, "image.jpg", "changed") == "deferred:source_changed"
    monkeypatch.setattr(checks, "_MAX_BYTES", 10)
    assert inspect(source, "image.jpg") == "deferred:byte_limit"
    with checks._CHECK_SLOT:
        assert inspect(source, "image.jpg") == "deferred:busy"


def test_pdf_structure_does_not_render_large_pages(tmp_path):
    fitz = pytest.importorskip("fitz")
    source = tmp_path / "upload"
    with fitz.open() as pdf:
        pdf.new_page(width=4960, height=7015)
        source.write_bytes(pdf.tobytes())
    assert inspect(source, "scan.pdf") == "ok:pdf_structure"
    source.write_bytes(b"%PDF-1.4\nbroken\n%%EOF")
    assert inspect(source, "scan.pdf") == "suspect:pdf_structure"
