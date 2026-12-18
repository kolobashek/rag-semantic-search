"""Keep PyMuPDF on one thread per process, even with parallel file readers."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


_reader = ThreadPoolExecutor(max_workers=1, thread_name_prefix="pdf-reader")


def _read_pages(path: Path) -> tuple[list[tuple[int, str]], dict]:
    import fitz

    with fitz.open(str(path)) as doc:
        pages = [(number, text) for number, page in enumerate(doc, 1)
                 if (text := page.get_text()) and text.strip()]
        try:
            meta = dict(doc.metadata or {})
        except Exception:
            # Damaged properties must not discard an otherwise readable text layer.
            meta = {}
        return pages, meta


def _read_metadata(path: Path) -> dict:
    import fitz

    with fitz.open(str(path)) as doc:
        return dict(doc.metadata or {})


def _page_count(path: Path) -> int:
    import fitz

    with fitz.open(str(path)) as doc:
        return int(doc.page_count)


# Only detached Python values cross this boundary. In particular, OCR callbacks
# must stay on the calling thread, which owns the archive member's identity.
def text_pages(path: Path) -> tuple[list[tuple[int, str]], dict]:
    return _reader.submit(_read_pages, path).result()


def metadata(path: Path) -> dict:
    return _reader.submit(_read_metadata, path).result()


def page_count(path: Path) -> int:
    return _reader.submit(_page_count, path).result()
