"""Bounded format diagnostics. A warning must never discard a user's upload."""
from __future__ import annotations

import hashlib
import logging
import threading
from io import BytesIO
from pathlib import Path

from .. import pdf_reader

logger = logging.getLogger(__name__)
_CHECK_SLOT = threading.BoundedSemaphore(1)
_MAX_BYTES = 32 * 1024**2
_MAX_PIXELS = 40_000_000
_IMAGES = {".jpg": "JPEG", ".jpeg": "JPEG", ".png": "PNG", ".tif": "TIFF",
           ".tiff": "TIFF", ".gif": "GIF", ".bmp": "BMP", ".webp": "WEBP"}


def _inspect(data: bytes, suffix: str) -> str:
    if not data or not data.strip(b"\0"):
        return "suspect:no_data"
    if suffix == ".pdf":
        if data.startswith(b"\xff\xd8\xff") and b"%PDF-" not in data[:1024]:
            # Only identify a mislabeled scan if it passes the normal bounded decoder.
            image_status = _inspect(data, ".jpg")
            return "suspect:jpeg_as_pdf" if image_status == "ok:image" else image_status
        if b"%PDF-" not in data[:1024] or b"%%EOF" not in data[-4096:]:
            return "suspect:pdf_boundary"
        try:
            return pdf_reader.inspect_structure(data)
        except (ValueError, RuntimeError):
            return "suspect:pdf_structure"

    from PIL import Image

    try:
        with Image.open(BytesIO(data), formats=[_IMAGES[suffix]]) as image:
            remaining = _MAX_PIXELS
            for frame in range(32):
                if frame:
                    try:
                        image.seek(frame)
                    except EOFError:
                        return "ok:image"
                remaining -= image.width * image.height
                if remaining < 0:
                    return "deferred:pixel_limit"
                image.load()
            return "deferred:frame_limit"
    except Image.DecompressionBombError:
        return "deferred:pixel_limit"
    except (OSError, ValueError, SyntaxError):
        return "suspect:image_decode"


def check_incoming(source: Path, filename: str, checksum: str) -> str:
    suffix = Path(filename).suffix.lower()
    if suffix != ".pdf" and suffix not in _IMAGES:
        return "not_applicable"
    if not _CHECK_SLOT.acquire(blocking=False):
        status = "deferred:busy"
    else:
        try:
            status = "deferred:byte_limit"
            if source.stat().st_size <= _MAX_BYTES:
                with source.open("rb") as stream:
                    data = stream.read(_MAX_BYTES + 1)
                if len(data) <= _MAX_BYTES:
                    if hashlib.sha256(data).hexdigest() != checksum:
                        status = "deferred:source_changed"
                    else:
                        status = _inspect(data, suffix)
        except Exception as exc:
            status = f"deferred:{type(exc).__name__}"
        finally:
            _CHECK_SLOT.release()
    if not status.startswith("ok:"):
        logger.warning("upload_integrity status=%s format=%s sha256_prefix=%.16s", status, suffix, checksum)
    return status
