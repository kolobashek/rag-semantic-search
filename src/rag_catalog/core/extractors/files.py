"""Document and image text extraction helpers.

These functions deliberately return an empty string on recoverable extraction
errors. The indexer owns telemetry/stage accounting; extractors only read files
and log the concrete failure.
"""

from __future__ import annotations

import csv
import html as html_lib
import logging
import os
import re
import shutil
import subprocess
import tempfile
from importlib import import_module
from io import BytesIO
from pathlib import Path
from typing import Any, Callable, Iterator
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile

from docx import Document
from openpyxl import load_workbook

from rag_catalog.core import pdf_reader
from rag_catalog.core.ocr_runtime import apply_tesseract_runtime

from .contract import ExtractedDocument, TextBlock, UnreadableSourceError, document_from_legacy_text
from .embedded_media import (
    DEFAULT_MAX_IMAGES,
    DEFAULT_OCR_LANG,
    extract_embedded_media_blocks,
    merge_diagnostics,
)

logger = logging.getLogger(__name__)

_XLSX_MAIN_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_PROJECT_ROOT = Path(__file__).resolve().parents[4]
_TOOLS_ROOT = _PROJECT_ROOT / "tools"
_DEFAULT_PDF_OCR_BATCH_PAGES = 8
_OCR_LONG_EDGE = 7015  # A4 at 600 dpi, under 50 MP even for square pages


def _starts_with(path: Path, magic: bytes) -> bool:
    try:
        with path.open("rb") as stream:
            return stream.read(len(magic)) == magic
    except OSError:
        return False  # Let the regular reader report the actual error.


def _load_xlsx_workbook(filepath: Path, *, read_only: bool = True, data_only: bool = True) -> Any:
    """Load XLSX, tolerating archives with incorrectly cased sharedStrings path."""
    try:
        if filepath.suffix.lower() == ".xls":
            # openpyxl rejects the suffix before inspecting the OOXML package.
            with filepath.open("rb") as stream:
                data = stream.read((32 << 20) + 1)
            if len(data) > 32 << 20:
                raise ValueError("Oversized mislabelled workbook")
            return load_workbook(BytesIO(data), read_only=read_only, data_only=data_only)
        return load_workbook(filepath, read_only=read_only, data_only=data_only)
    except KeyError as exc:
        message = str(exc)
        if "xl/sharedStrings.xml" not in message:
            raise

    buffer = BytesIO()
    with ZipFile(filepath, "r") as src, ZipFile(buffer, "w") as dst:
        names = set(src.namelist())
        has_expected = "xl/sharedStrings.xml" in names
        for info in src.infolist():
            name = info.filename
            next_name = name
            if not has_expected and name.lower() == "xl/sharedstrings.xml":
                next_name = "xl/sharedStrings.xml"
            dst.writestr(next_name, src.read(name))
    buffer.seek(0)
    return load_workbook(buffer, read_only=read_only, data_only=data_only)


def _xlsx_cell_text(cell: ElementTree.Element, shared_strings: list[str]) -> str:
    cell_type = cell.attrib.get("t", "")
    if cell_type == "inlineStr":
        return "".join(node.text or "" for node in cell.iter(f"{_XLSX_MAIN_NS}t")).strip()

    value = cell.find(f"{_XLSX_MAIN_NS}v")
    if value is None or value.text is None:
        return ""

    text = value.text.strip()
    if cell_type == "s":
        try:
            return shared_strings[int(text)]
        except (IndexError, ValueError):
            return ""
    if cell_type == "b":
        return "TRUE" if text == "1" else "FALSE"
    return text


def _read_xlsx_shared_strings(zf: ZipFile) -> list[str]:
    try:
        with zf.open("xl/sharedStrings.xml") as fh:
            root = ElementTree.parse(fh).getroot()
    except KeyError:
        return []

    strings: list[str] = []
    for item in root.findall(f"{_XLSX_MAIN_NS}si"):
        strings.append("".join(node.text or "" for node in item.iter(f"{_XLSX_MAIN_NS}t")).strip())
    return strings


def _extract_xlsx_zip_fallback(filepath: Path, *, max_chars: int = 0) -> str:
    """Best-effort XLSX parser for damaged archives openpyxl refuses to load."""
    parts: list[str] = []
    total_chars = 0
    done = False
    with ZipFile(filepath, "r") as zf:
        shared_strings = _read_xlsx_shared_strings(zf)
        worksheet_names = sorted(name for name in zf.namelist() if name.startswith("xl/worksheets/sheet") and name.endswith(".xml"))
        for idx, name in enumerate(worksheet_names, start=1):
            if done:
                break
            has_rows = False
            with zf.open(name) as fh:
                for _, row in ElementTree.iterparse(fh, events=("end",)):
                    if row.tag != f"{_XLSX_MAIN_NS}row":
                        continue
                    row_text = _spreadsheet_row_text(
                        _xlsx_cell_text(cell, shared_strings) for cell in row.findall(f"{_XLSX_MAIN_NS}c")
                    )
                    row.clear()
                    if not row_text:
                        continue
                    if not has_rows:
                        parts.append(f"Лист: sheet{idx}")
                        has_rows = True
                    parts.append(row_text)
                    total_chars += len(row_text)
                    if max_chars and total_chars >= max_chars:
                        done = True
                        break
    return "\n".join(parts)


def _embedded_media_blocks(
    filepath: Path,
    *,
    include_embedded: bool,
    skip_ocr: bool,
    tesseract_cmd: str,
    ocr_lang: str,
    tesseract_config: str,
    max_embedded_images: int,
    max_chars: int,
    metadata: dict[str, Any],
) -> list[TextBlock]:
    """Shared tail for OOXML extractors: nested documents + OCR of pasted images."""
    if not include_embedded:
        return []
    diagnostics: dict[str, Any] = {}
    blocks = extract_embedded_media_blocks(
        filepath,
        tesseract_cmd=tesseract_cmd,
        lang=ocr_lang or DEFAULT_OCR_LANG,
        tesseract_config=tesseract_config,
        max_images=max_embedded_images,
        max_chars=max_chars,
        skip_ocr=skip_ocr,
        diagnostics=diagnostics,
    )
    merge_diagnostics(metadata, diagnostics)
    return blocks


def _docx_paragraph_texts(container: Any) -> list[str]:
    parts = [p.text for p in container.paragraphs]
    for table in container.tables:
        for row in table.rows:
            for cell in row.cells:
                parts.append(cell.text)
    return parts


def _docx_header_footer_blocks(doc: Any) -> list[TextBlock]:
    """Headers/footers of every section (skipping ones linked to the previous section)."""
    blocks: list[TextBlock] = []
    seen: set[str] = set()
    for section in doc.sections:
        for kind, parts in (
            ("header", (section.header, section.first_page_header, section.even_page_header)),
            ("footer", (section.footer, section.first_page_footer, section.even_page_footer)),
        ):
            for part in parts:
                try:
                    if part.is_linked_to_previous:
                        continue
                    text = "\n".join(t for t in _docx_paragraph_texts(part) if t.strip()).strip()
                except Exception as exc:
                    logger.debug("DOCX %s: %s", kind, exc)
                    continue
                if text and text not in seen:
                    seen.add(text)
                    blocks.append(TextBlock(text=text, section=kind))
    return blocks


def _docx_textbox_texts(root: Any) -> list[str]:
    """Text boxes (w:txbxContent) — Word stores them twice (DrawingML + VML), hence dedup."""
    texts: list[str] = []
    seen: set[str] = set()
    w = f"{{{_W_NS}}}"
    for content in root.iter(f"{w}txbxContent"):
        paragraphs = []
        for paragraph in content.iter(f"{w}p"):
            line = "".join(node.text or "" for node in paragraph.iter(f"{w}t")).strip()
            if line:
                paragraphs.append(line)
        text = "\n".join(paragraphs)
        if text and text not in seen:
            seen.add(text)
            texts.append(text)
    return texts


def _docx_notes_text(filepath: Path, member: str) -> str:
    """Footnotes/endnotes from word/footnotes.xml or word/endnotes.xml."""
    w = f"{{{_W_NS}}}"
    try:
        with ZipFile(filepath, "r") as zf:
            if member not in zf.namelist():
                return ""
            with zf.open(member) as fh:
                root = ElementTree.parse(fh).getroot()
    except Exception as exc:
        logger.debug("DOCX %s: %s", member, exc)
        return ""
    lines: list[str] = []
    for note in root:
        note_id = note.attrib.get(f"{w}id", "")
        if note_id in {"-1", "0"}:  # separator / continuation separator
            continue
        text = " ".join(node.text or "" for node in note.iter(f"{w}t")).strip()
        if text:
            lines.append(f"[{note_id}] {text}" if note_id else text)
    return "\n".join(lines)


def _docx_body_fallback(path: Path, max_chars: int) -> str:
    """Read body paragraphs and table cells even when a header relationship is broken."""
    namespace = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
    parts = []
    length = 0
    with ZipFile(path) as archive, archive.open("word/document.xml") as body:
        for _, paragraph in ElementTree.iterparse(body, events=("end",)):
            if paragraph.tag != namespace + "p":
                continue
            text = "".join(t.text or "" for t in paragraph.iter(namespace + "t")).strip()
            paragraph.clear()
            if text:
                parts.append(text)
                length += len(text) + 1
                if max_chars and length >= max_chars:
                    break
    return "\n".join(parts)[:max_chars or None]


def extract_docx_document(
    filepath: Path,
    *,
    max_chars: int = 0,
    include_embedded: bool = True,
    skip_ocr: bool = False,
    tesseract_cmd: str = "",
    ocr_lang: str = DEFAULT_OCR_LANG,
    tesseract_config: str = "",
    max_embedded_images: int = DEFAULT_MAX_IMAGES,
) -> ExtractedDocument:
    """Extract DOCX as blocks: body, headers/footers, text boxes, notes, embedded media.

    Embedded images are OCR'd unless ``skip_ocr``; in that case the number of
    OCR-worthy images is reported in ``metadata["embedded_images"]`` together
    with ``metadata["ocr_skipped"] = True`` so the indexer can defer the file.
    """
    metadata: dict[str, Any] = {}
    blocks: list[TextBlock] = []
    try:
        doc = Document(filepath)
        body = "\n".join(_docx_paragraph_texts(doc)).strip()
        if max_chars:
            body = body[:max_chars]
        if body.strip():
            blocks.append(TextBlock(text=body))
        blocks.extend(_docx_header_footer_blocks(doc))
        try:
            for text in _docx_textbox_texts(doc.element):
                blocks.append(TextBlock(text=text, section="textbox"))
        except Exception as exc:
            logger.debug("DOCX textbox %s: %s", filepath.name, exc)
        for member, section in (("word/footnotes.xml", "footnotes"), ("word/endnotes.xml", "endnotes")):
            text = _docx_notes_text(filepath, member)
            if text:
                blocks.append(TextBlock(text=text, section=section))
    except Exception as exc:
        if isinstance(exc, BadZipFile) and _starts_with(filepath, b"%PDF-"):
            result = extract_pdf_document(filepath, skip_ocr=True)
            return ExtractedDocument(result.blocks, {**result.metadata, "detected_format": "pdf"}, result.read_error)
        if not isinstance(exc, KeyError) or not re.search(r"word/(?:header|footer)\d+\.xml", str(exc)):
            logger.warning("Ошибка чтения DOCX %s: %s", filepath, exc)
            return ExtractedDocument.failed_read(exc)
        try:
            body = _docx_body_fallback(filepath, max_chars)
        except Exception as fallback_exc:
            return ExtractedDocument.failed_read(fallback_exc)
        if not body:
            return ExtractedDocument.failed_read(exc)
        blocks = [TextBlock(text=body)]
        metadata["fallback"] = "docx_body"

    blocks.extend(
        _embedded_media_blocks(
            filepath,
            include_embedded=include_embedded,
            skip_ocr=skip_ocr,
            tesseract_cmd=tesseract_cmd,
            ocr_lang=ocr_lang,
            tesseract_config=tesseract_config,
            max_embedded_images=max_embedded_images,
            max_chars=max_chars,
            metadata=metadata,
        )
    )
    return ExtractedDocument(blocks=tuple(blocks), metadata=metadata)


def extract_docx(filepath: Path, **kwargs: Any) -> str:
    """Extract text from DOCX (legacy plain-text API; see extract_docx_document).

    OCR of embedded images is off by default here because the plain-text API
    cannot report diagnostics; pass ``skip_ocr=False`` explicitly to enable it.
    """
    kwargs.setdefault("skip_ocr", True)
    return extract_docx_document(filepath, **kwargs).text


def extract_rtf(filepath: Path, *, max_chars: int = 0) -> str:
    """Extract text from RTF without requiring optional dependencies."""
    try:
        raw = _read_text_file(filepath, max_chars=0)
        try:
            from striprtf.striprtf import rtf_to_text  # type: ignore  # noqa: PLC0415

            text = rtf_to_text(raw)
            return text[:max_chars] if max_chars else text
        except Exception:
            pass

        text = re.sub(r"\\'[0-9a-fA-F]{2}", " ", raw)
        text = re.sub(r"\\[a-zA-Z]+-?\d* ?", " ", text)
        text = text.replace(r"\~", " ").replace(r"\_", "-")
        text = text.replace("{", " ").replace("}", " ").replace("\\", " ")
        text = re.sub(r"\s+", " ", text).strip()
        return text[:max_chars] if max_chars else text
    except Exception as exc:
        logger.warning("Ошибка чтения RTF %s: %s", filepath, exc)
        return ""


def extract_pptx(filepath: Path, *, max_chars: int = 0) -> str:
    """Extract slide text from PPTX by reading slide XML."""
    try:
        parts: list[str] = []
        total = 0
        done = False
        with ZipFile(filepath, "r") as zf:
            slide_names = sorted(
                name for name in zf.namelist()
                if name.startswith("ppt/slides/slide") and name.endswith(".xml")
            )
            for idx, name in enumerate(slide_names, start=1):
                if done:
                    break
                root = ElementTree.parse(zf.open(name)).getroot()
                texts = [node.text or "" for node in root.iter() if node.tag.endswith("}t") and (node.text or "").strip()]
                slide_text = " ".join(text.strip() for text in texts if text.strip())
                if slide_text:
                    row = f"Слайд: {idx}\n{slide_text}"
                    parts.append(row)
                    total += len(row)
                    if max_chars and total >= max_chars:
                        done = True
        return "\n".join(parts)
    except Exception as exc:
        logger.warning("Ошибка чтения PPTX %s: %s", filepath, exc)
        return ""


def extract_pptx_document(
    filepath: Path,
    *,
    max_chars: int = 0,
    include_embedded: bool = True,
    skip_ocr: bool = False,
    tesseract_cmd: str = "",
    ocr_lang: str = DEFAULT_OCR_LANG,
    tesseract_config: str = "",
    max_embedded_images: int = DEFAULT_MAX_IMAGES,
) -> ExtractedDocument:
    """Extract slide text from PPTX as structured slide blocks (+ embedded media)."""
    metadata: dict[str, Any] = {}
    try:
        blocks: list[TextBlock] = []
        total = 0
        done = False
        with ZipFile(filepath, "r") as zf:
            slide_names = sorted(
                name for name in zf.namelist()
                if name.startswith("ppt/slides/slide") and name.endswith(".xml")
            )
            for idx, name in enumerate(slide_names, start=1):
                if done:
                    break
                root = ElementTree.parse(zf.open(name)).getroot()
                texts = [node.text or "" for node in root.iter() if node.tag.endswith("}t") and (node.text or "").strip()]
                slide_text = " ".join(text.strip() for text in texts if text.strip())
                if slide_text:
                    blocks.append(TextBlock(text=slide_text, slide=idx))
                    total += len(slide_text)
                    if max_chars and total >= max_chars:
                        done = True
    except Exception as exc:
        logger.warning("Ошибка чтения PPTX %s: %s", filepath, exc)
        return ExtractedDocument.failed_read(exc)

    blocks.extend(
        _embedded_media_blocks(
            filepath,
            include_embedded=include_embedded,
            skip_ocr=skip_ocr,
            tesseract_cmd=tesseract_cmd,
            ocr_lang=ocr_lang,
            tesseract_config=tesseract_config,
            max_embedded_images=max_embedded_images,
            max_chars=max_chars,
            metadata=metadata,
        )
    )
    return ExtractedDocument(blocks=tuple(blocks), metadata=metadata)


def _first_existing_tool(*paths: Path) -> str:
    for path in paths:
        if path.exists():
            return str(path)
    return ""


def _resolve_env_tool(*env_names: str) -> str:
    for name in env_names:
        value = os.environ.get(name, "").strip()
        if value and Path(value).exists():
            return value
    return ""


def _resolve_antiword() -> str:
    resolved = (
        _resolve_env_tool("RAG_ANTIWORD_CMD", "ANTIWORD")
        or _first_existing_tool(
            _TOOLS_ROOT / "antiword" / "antiword.exe",
            _TOOLS_ROOT / "antiword" / "bin" / "antiword.exe",
            _TOOLS_ROOT / "antiword" / "antiword",
            _TOOLS_ROOT / "antiword" / "bin" / "antiword",
        )
        or shutil.which("antiword")
        or ""
    )
    if resolved:
        return resolved
    try:
        from doc2txt.antiword_wrapper import get_antiword_binary

        return str(get_antiword_binary())
    except (ImportError, RuntimeError):
        return ""


def _antiword_environment(antiword: str) -> dict[str, str]:
    env = os.environ.copy()
    configured_home = str(os.environ.get("RAG_ANTIWORD_HOME") or "").strip()
    if configured_home and Path(configured_home).is_dir():
        env["ANTIWORDHOME"] = configured_home
        return env

    binary_path = Path(antiword).resolve()
    for parent in binary_path.parents:
        bundled_home = parent / "antiword_share"
        if bundled_home.is_dir():
            env["ANTIWORDHOME"] = str(bundled_home)
            break
    return env


def _resolve_soffice() -> str:
    program_files = Path(os.environ.get("ProgramFiles", r"C:\Program Files"))
    program_files_x86 = Path(
        os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)")
    )
    return (
        _resolve_env_tool("RAG_SOFFICE_CMD", "RAG_LIBREOFFICE_CMD", "SOFFICE")
        or _first_existing_tool(
            _TOOLS_ROOT / "libreoffice" / "program" / "soffice.exe",
            _TOOLS_ROOT / "LibreOffice" / "program" / "soffice.exe",
            _TOOLS_ROOT / "LibreOfficePortable" / "App" / "libreoffice" / "program" / "soffice.exe",
            _TOOLS_ROOT / "LibreOfficePortable" / "App" / "LibreOffice" / "program" / "soffice.exe",
            _TOOLS_ROOT / "libreoffice" / "program" / "soffice",
            _TOOLS_ROOT / "LibreOffice" / "program" / "soffice",
            program_files / "LibreOffice" / "program" / "soffice.exe",
            program_files_x86 / "LibreOffice" / "program" / "soffice.exe",
        )
        or shutil.which("soffice")
        or shutil.which("libreoffice")
        or ""
    )


def _libreoffice_environment() -> dict[str, str]:
    """Keep headless document conversion away from desktop printer dialogs."""
    env = os.environ.copy()
    env["SAL_DISABLE_PRINTERLIST"] = "1"
    env.setdefault("SAL_USE_VCLPLUGIN", "svp")
    return env


_DOC_TEXT_RUN_RE = re.compile(
    r"[A-Za-zА-Яа-яЁё0-9][A-Za-zА-Яа-яЁё0-9\s,.;:!?()\[\]{}№\"'«»%+\-_/\\]{5,}"
)
_DOC_SMALL_FALLBACK_MIN_READ_BYTES = 256 * 1024
_DOC_SMALL_FALLBACK_MAX_READ_BYTES = 2 * 1024 * 1024


def _clean_doc_text_run(text: str) -> str:
    cleaned = re.sub(r"\s+", " ", text.replace("\x00", " ")).strip()
    return cleaned.strip(" ,.;:-_")


def _looks_like_doc_text(text: str) -> bool:
    if len(text) < 8:
        return False
    letters = sum(1 for char in text if char.isalpha())
    allowed = sum(1 for char in text if char.isalnum() or char.isspace() or char in ".,;:!?()[]{}№\"'«»%+-_/\\")
    return letters >= 3 and allowed / max(1, len(text)) >= 0.85


def _extract_doc_binary_fallback(filepath: Path, *, max_chars: int = 0) -> str:
    """Last-resort DOC text extraction without external binaries.

    Legacy .doc is an OLE binary container. A full parser is better, but many
    files still keep human text as UTF-16LE or Windows-1251 runs. This fallback
    extracts only conservative printable runs so indexing is not completely
    blind when bundled converters are absent.
    """
    try:
        if max_chars:
            with filepath.open("rb") as fh:
                read_limit = min(
                    _DOC_SMALL_FALLBACK_MAX_READ_BYTES,
                    max(_DOC_SMALL_FALLBACK_MIN_READ_BYTES, int(max_chars) * 16),
                )
                data = fh.read(read_limit)
        else:
            data = filepath.read_bytes()
    except Exception as exc:
        logger.warning("DOC fallback: ошибка чтения %s: %s", filepath, exc)
        return ""

    candidates: list[str] = []
    seen: set[str] = set()
    for encoding in ("utf-16le", "cp1251"):
        try:
            decoded = data.decode(encoding, errors="ignore")
        except Exception:
            continue
        for match in _DOC_TEXT_RUN_RE.finditer(decoded):
            run = _clean_doc_text_run(match.group(0))
            if not _looks_like_doc_text(run):
                continue
            key = run.casefold()
            if key in seen:
                continue
            seen.add(key)
            candidates.append(run)
            if max_chars and sum(len(item) + 1 for item in candidates) >= max_chars:
                break
        if max_chars and sum(len(item) + 1 for item in candidates) >= max_chars:
            break

    text = "\n".join(candidates).strip()
    if max_chars:
        text = text[:max_chars]
    if text:
        logger.info("DOC %s прочитан бинарным fallback без antiword/LibreOffice", filepath)
    return text


def extract_doc(filepath: Path, *, max_chars: int = 0) -> str:
    """Best-effort extraction for legacy binary DOC via bundled tools or fallback."""
    antiword = _resolve_antiword()
    if antiword:
        try:
            proc = subprocess.run(
                [antiword, str(filepath)],
                capture_output=True,
                text=True,
                timeout=30,
                encoding="utf-8",
                errors="replace",
                env=_antiword_environment(antiword),
                **_windows_hidden_popen_kwargs(),
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return proc.stdout[:max_chars] if max_chars else proc.stdout
            logger.warning("antiword не извлёк DOC %s: %s", filepath, (proc.stderr or "").strip())
        except Exception as exc:
            logger.warning("antiword: ошибка чтения DOC %s: %s", filepath, exc)

    soffice = _resolve_soffice()
    if soffice:
        try:
            with tempfile.TemporaryDirectory(prefix="rag_doc_") as tmp:
                temp_root = Path(tmp)
                local_source = temp_root / filepath.name
                shutil.copy2(filepath, local_source)
                profile_uri = (temp_root / "profile").resolve().as_uri()
                proc = subprocess.run(
                    [
                        soffice,
                        f"-env:UserInstallation={profile_uri}",
                        "--headless",
                        "--invisible",
                        "--nologo",
                        "--nodefault",
                        "--nofirststartwizard",
                        "--norestore",
                        "--nolockcheck",
                        "--convert-to",
                        "txt:Text",
                        "--outdir",
                        tmp,
                        str(local_source),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=40,
                    encoding="utf-8",
                    errors="replace",
                    env=_libreoffice_environment(),
                    **_windows_hidden_popen_kwargs(),
                )
                out_path = temp_root / (filepath.stem + ".txt")
                if proc.returncode == 0 and out_path.exists():
                    text = _read_text_file(out_path, max_chars=max_chars)
                    if text.strip():
                        return text
                logger.warning("LibreOffice не извлёк DOC %s: %s", filepath, (proc.stderr or "").strip())
        except Exception as exc:
            logger.warning("LibreOffice: ошибка чтения DOC %s: %s", filepath, exc)

    fallback = _extract_doc_binary_fallback(filepath, max_chars=max_chars)
    if fallback:
        return fallback

    logger.warning(
        "DOC %s не прочитан: добавьте antiword или LibreOffice в tools/ либо задайте RAG_ANTIWORD_CMD/RAG_SOFFICE_CMD",
        filepath,
    )
    return ""


def _spreadsheet_row_text(row: Any) -> str:
    values = []
    for cell in row:
        if cell is None:
            continue
        value = str(cell).strip()
        if value:
            values.append(value)
    text = " | ".join(values)
    if text and not re.sub(r"[\W_]+", "", text, flags=re.UNICODE):
        return ""
    return text


def _can_read_sheet_xml(exc: Exception) -> bool:
    return ("xl/sharedStrings.xml" in str(exc) or "stylesheet" in str(exc).lower()
            or (isinstance(exc, TypeError) and str(exc) == "expected <class 'int'>"))


def _xlsx_rows(sheet: Any) -> Iterator[Any]:
    # Exporters can declare A1 even when sheetData contains hundreds of rows.
    # In read-only mode use the streamed XML, not the advertised rectangle.
    sheet.reset_dimensions()
    return sheet.iter_rows(values_only=True)


def extract_xlsx(filepath: Path, *, max_chars: int = 0) -> str:
    """Extract text from XLSX with optional early stop by accumulated chars."""
    wb: Any | None = None
    try:
        wb = _load_xlsx_workbook(filepath, read_only=True, data_only=True)
        parts: list[str] = []
        total_chars = 0
        done = False
        for ws in wb.worksheets:
            if done:
                break
            sheet_name = ws.title
            parts.append(f"Лист: {sheet_name}")
            for row in _xlsx_rows(ws):
                row_text = _spreadsheet_row_text(row)
                if row_text:
                    parts.append(row_text)
                    total_chars += len(row_text)
                    if max_chars and total_chars >= max_chars:
                        done = True
                        break
        return "\n".join(parts)
    except (KeyError, ValueError, TypeError) as exc:
        if _can_read_sheet_xml(exc):
            try:
                text = _extract_xlsx_zip_fallback(filepath, max_chars=max_chars)
                logger.info("XLSX %s прочитан из XML листов", filepath)
                return text
            except Exception as fallback_exc:
                logger.warning("Ошибка fallback-чтения XLSX %s: %s", filepath, fallback_exc)
                return ""
        logger.warning("Ошибка чтения XLSX %s: %s", filepath, exc)
        return ""
    except Exception as exc:
        logger.warning("Ошибка чтения XLSX %s: %s", filepath, exc)
        return ""
    finally:
        if wb is not None:
            try:
                wb.close()
            except Exception:
                pass


def extract_xlsx_document(
    filepath: Path,
    *,
    max_chars: int = 0,
    include_embedded: bool = True,
    skip_ocr: bool = False,
    tesseract_cmd: str = "",
    ocr_lang: str = DEFAULT_OCR_LANG,
    tesseract_config: str = "",
    max_embedded_images: int = DEFAULT_MAX_IMAGES,
) -> ExtractedDocument:
    """Extract XLSX rows as structured sheet/row blocks (+ embedded media)."""
    wb: Any | None = None
    blocks: list[TextBlock] = []
    try:
        wb = _load_xlsx_workbook(filepath, read_only=True, data_only=True)
        total_chars = 0
        done = False
        for ws in wb.worksheets:
            if done:
                break
            sheet_name = str(ws.title)
            for row_idx, row in enumerate(_xlsx_rows(ws), start=1):
                row_text = _spreadsheet_row_text(row)
                if not row_text:
                    continue
                blocks.append(TextBlock(text=row_text, sheet=sheet_name, row_start=row_idx, row_end=row_idx))
                total_chars += len(row_text)
                if max_chars and total_chars >= max_chars:
                    done = True
                    break
    except (KeyError, ValueError, TypeError) as exc:
        if _can_read_sheet_xml(exc):
            try:
                text = _extract_xlsx_zip_fallback(filepath, max_chars=max_chars)
                if not text:
                    return ExtractedDocument.failed_read(exc)
                logger.info("XLSX %s прочитан из XML листов", filepath)
                blocks = list(document_from_legacy_text(text).blocks)
            except Exception as fallback_exc:
                logger.warning("Ошибка fallback-чтения XLSX %s: %s", filepath, fallback_exc)
                return ExtractedDocument.failed_read(fallback_exc)
        else:
            logger.warning("Ошибка чтения XLSX %s: %s", filepath, exc)
            return ExtractedDocument.failed_read(exc)
    except Exception as exc:
        logger.warning("Ошибка чтения XLSX %s: %s", filepath, exc)
        return ExtractedDocument.failed_read(exc)
    finally:
        if wb is not None:
            try:
                wb.close()
            except Exception:
                pass

    metadata: dict[str, Any] = {}
    blocks.extend(
        _embedded_media_blocks(
            filepath,
            include_embedded=include_embedded,
            skip_ocr=skip_ocr,
            tesseract_cmd=tesseract_cmd,
            ocr_lang=ocr_lang,
            tesseract_config=tesseract_config,
            max_embedded_images=max_embedded_images,
            max_chars=max_chars,
            metadata=metadata,
        )
    )
    return ExtractedDocument(blocks=tuple(blocks), metadata=metadata)


def extract_xls(filepath: Path, *, max_chars: int = 0) -> str:
    """Extract text from legacy XLS files via xlrd."""
    try:
        import xlrd  # type: ignore
    except ImportError:
        logger.warning("xlrd не установлен. Установите: pip install xlrd")
        return ""
    try:
        wb = xlrd.open_workbook(str(filepath))
        parts: list[str] = []
        total_chars = 0
        done = False
        for sheet in wb.sheets():
            if done:
                break
            parts.append(f"Лист: {sheet.name}")
            for row_idx in range(sheet.nrows):
                row = sheet.row_values(row_idx)
                row_text = _spreadsheet_row_text(row)
                if row_text:
                    parts.append(row_text)
                    total_chars += len(row_text)
                    if max_chars and total_chars >= max_chars:
                        done = True
                        break
        return "\n".join(parts)
    except Exception as exc:
        logger.warning("Ошибка чтения XLS %s: %s", filepath, exc)
        return ""


def extract_xls_document(filepath: Path, *, max_chars: int = 0) -> ExtractedDocument:
    """Extract XLS rows as structured sheet/row blocks."""
    try:
        import xlrd  # type: ignore
    except ImportError as exc:
        logger.warning("xlrd не установлен. Установите: pip install xlrd")
        return ExtractedDocument.failed_read(exc)
    try:
        wb = xlrd.open_workbook(str(filepath))
        blocks: list[TextBlock] = []
        total_chars = 0
        done = False
        for sheet in wb.sheets():
            if done:
                break
            for row_idx in range(sheet.nrows):
                row = sheet.row_values(row_idx)
                row_text = _spreadsheet_row_text(row)
                if not row_text:
                    continue
                row_number = row_idx + 1
                blocks.append(TextBlock(text=row_text, sheet=str(sheet.name), row_start=row_number, row_end=row_number))
                total_chars += len(row_text)
                if max_chars and total_chars >= max_chars:
                    done = True
                    break
        return ExtractedDocument(blocks=tuple(blocks))
    except Exception as exc:
        logger.warning("Ошибка чтения XLS %s: %s", filepath, exc)
        return ExtractedDocument.failed_read(exc)


def _moxcel_text(filepath: Path, max_chars: int) -> str:
    # 1C serializes cell labels as {"#","..."}. Do not index formatting records or macros.
    parts = []
    length = 0
    with filepath.open("rb") as stream:
        if not stream.read(16).endswith(b"\xef\xbb\xbf"):
            raise ValueError("Unsupported MOXCEL header")
        for line in stream:
            match = re.fullmatch(rb'\{"#","((?:[^"]|"")*)"\},?', line.strip())
            if match:
                value = match[1].decode("utf-8").replace('""', '"').strip()
                if value:
                    parts.append(value)
                    length += len(value) + 1
                    if max_chars and length >= max_chars:
                        break
    if not parts:
        raise ValueError("No readable MOXCEL cells")
    return "\n".join(parts)[:max_chars or None]


def extract_spreadsheet(filepath: Path, *, max_chars: int = 0) -> str:
    """Route spreadsheet extraction by extension."""
    ext = filepath.suffix.lower()
    if ext == ".xls" and _starts_with(filepath, b"PK\x03\x04"):
        return extract_xlsx(filepath, max_chars=max_chars)
    if ext in {".xls", ".xlsx", ".xlsm"} and _starts_with(filepath, b"MOXCEL"):
        return extract_spreadsheet_document(filepath, max_chars=max_chars, skip_ocr=True).text
    if ext == ".xls":
        logger.debug("Формат XLS — использую xlrd: %s", filepath.name)
        return extract_xls(filepath, max_chars=max_chars)
    if ext in {".xlsx", ".xlsm"}:
        logger.debug("Формат XLSX/XLSM — использую openpyxl: %s", filepath.name)
        return extract_xlsx(filepath, max_chars=max_chars)
    logger.warning("Неизвестное табличное расширение: %s", ext)
    return ""


def extract_spreadsheet_document(filepath: Path, *, max_chars: int = 0, **embedded_kwargs: Any) -> ExtractedDocument:
    """Route structured spreadsheet extraction by extension.

    ``embedded_kwargs`` (skip_ocr, tesseract_cmd, ocr_lang, tesseract_config,
    max_embedded_images, include_embedded) are forwarded to
    :func:`extract_xlsx_document`; legacy XLS has no embedded media support.
    """
    ext = filepath.suffix.lower()
    if ext == ".xls" and _starts_with(filepath, b"PK\x03\x04"):
        return extract_xlsx_document(filepath, max_chars=max_chars, **embedded_kwargs)
    if ext in {".xls", ".xlsx", ".xlsm"} and _starts_with(filepath, b"MOXCEL"):
        try:
            text = _moxcel_text(filepath, max_chars)
            return ExtractedDocument((TextBlock(text=text),), {"detected_format": "moxcel"})
        except (OSError, ValueError) as exc:
            return ExtractedDocument.failed_read(exc)
    if ext == ".xls":
        logger.debug("Формат XLS — использую xlrd: %s", filepath.name)
        return extract_xls_document(filepath, max_chars=max_chars)
    if ext in {".xlsx", ".xlsm"}:
        logger.debug("Формат XLSX/XLSM — использую openpyxl: %s", filepath.name)
        return extract_xlsx_document(filepath, max_chars=max_chars, **embedded_kwargs)
    logger.warning("Неизвестное табличное расширение: %s", ext)
    return ExtractedDocument(blocks=())


def _read_text_file(filepath: Path, *, max_chars: int = 0) -> str:
    raw = filepath.read_bytes()
    if max_chars:
        raw = raw[: max(max_chars * 4, 4096)]
    for encoding in ("utf-8-sig", "utf-8", "cp1251", "cp866", "latin-1"):
        try:
            text = raw.decode(encoding)
            return text[:max_chars] if max_chars else text
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")[:max_chars] if max_chars else raw.decode("utf-8", errors="replace")


def extract_text(filepath: Path, *, max_chars: int = 0) -> str:
    """Extract plain text files with common Windows/Russian encodings."""
    try:
        return _read_text_file(filepath, max_chars=max_chars)
    except Exception as exc:
        logger.warning("Ошибка чтения TXT %s: %s", filepath, exc)
        return ""


def extract_html(filepath: Path, *, max_chars: int = 0) -> str:
    """Extract visible text from saved HTML/HTM files."""
    try:
        text = _read_text_file(filepath, max_chars=0)
        text = re.sub(r"(?is)<(script|style|noscript)\b.*?</\1>", " ", text)
        text = re.sub(r"(?i)<\s*br\s*/?\s*>", "\n", text)
        text = re.sub(r"(?i)</\s*(p|div|li|tr|td|th|h[1-6]|section|article|table)\s*>", "\n", text)
        text = re.sub(r"(?s)<[^>]+>", " ", text)
        text = html_lib.unescape(text)
        lines = [re.sub(r"[^\S\r\n]+", " ", line).strip() for line in text.splitlines()]
        cleaned = "\n".join(line for line in lines if line)
        return cleaned[:max_chars] if max_chars else cleaned
    except Exception as exc:
        logger.warning("Ошибка чтения HTML %s: %s", filepath, exc)
        return ""


def extract_csv(filepath: Path, *, max_chars: int = 0) -> str:
    """Extract CSV as readable row text, preserving delimiter-separated values."""
    try:
        text = _read_text_file(filepath, max_chars=0)
        sample = text[:4096]
        try:
            dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
        except csv.Error:
            dialect = csv.excel
        parts: list[str] = []
        total = 0
        reader = csv.reader(text.splitlines(), dialect)
        for row in reader:
            row_text = " | ".join(str(cell).strip() for cell in row if str(cell).strip())
            if not row_text:
                continue
            parts.append(row_text)
            total += len(row_text)
            if max_chars and total >= max_chars:
                break
        return "\n".join(parts)
    except Exception as exc:
        logger.warning("Ошибка чтения CSV %s: %s", filepath, exc)
        return ""


def extract_pdf(filepath: Path, *, skip_ocr: bool = False, ocr: Callable[[Path], str] | None = None) -> str:
    """Extract PDF text via pymupdf/pdfplumber, then OCR when text layer is empty."""
    try:
        pages, _ = pdf_reader.text_pages(filepath)
        parts = [f"Страница: {number}\n{text}" for number, text in pages]
        full_text = "\n".join(parts).strip()
        if full_text:
            return full_text
        if skip_ocr:
            logger.debug("Нет текстового слоя, OCR пропущен (--no-ocr): %s", filepath.name)
            return ""
        logger.info("Нет текстового слоя в %s — запуск OCR…", filepath.name)
        return ocr(filepath) if ocr else ""
    except ImportError:
        logger.debug("pymupdf не установлен, использую pdfplumber")
    except Exception as exc:
        logger.warning("pymupdf: ошибка чтения %s: %s", filepath.name, exc)
        return ""

    try:
        import pdfplumber  # type: ignore
    except ImportError:
        logger.warning("Ни pymupdf, ни pdfplumber не установлены. pip install pymupdf")
        return ""
    try:
        parts = []
        with pdfplumber.open(filepath) as pdf:
            for page_idx, page in enumerate(pdf.pages, start=1):
                text = page.extract_text()
                if text and text.strip():
                    parts.append(f"Страница: {page_idx}\n{text}")
        full_text = "\n".join(parts).strip()
        if full_text:
            return full_text
        if skip_ocr:
            logger.debug("Нет текстового слоя, OCR пропущен (--no-ocr): %s", filepath.name)
            return ""
        logger.info("Нет текстового слоя в %s — запуск OCR…", filepath.name)
        return ocr(filepath) if ocr else ""
    except Exception as exc:
        logger.warning("pdfplumber: ошибка чтения %s: %s", filepath.name, exc)
        return ""


def extract_pdf_document(
    filepath: Path,
    *,
    skip_ocr: bool = False,
    ocr: Callable[[Path], str] | None = None,
) -> ExtractedDocument:
    """Extract PDF text as page-level blocks, falling back to OCR legacy text."""
    try:
        pages, properties = pdf_reader.text_pages(filepath)
        meta = {"pdf_properties": _pdf_properties(properties)}
        blocks = [TextBlock(text=text.strip(), page=number) for number, text in pages]
        if blocks:
            return ExtractedDocument(blocks=tuple(blocks), metadata=meta)
        if skip_ocr:
            logger.debug("Нет текстового слоя, OCR пропущен (--no-ocr): %s", filepath.name)
            return ExtractedDocument(blocks=(), metadata=meta)
        logger.info("Нет текстового слоя в %s — запуск OCR…", filepath.name)
        scanned = document_from_legacy_text(ocr(filepath) if ocr else "")
        return ExtractedDocument(blocks=scanned.blocks, metadata=meta)
    except ImportError:
        logger.debug("pymupdf не установлен, использую pdfplumber")
    except Exception as exc:
        logger.warning("pymupdf: ошибка чтения %s: %s", filepath.name, exc)
        return ExtractedDocument.failed_read(exc)

    try:
        import pdfplumber  # type: ignore
    except ImportError as exc:
        logger.warning("Ни pymupdf, ни pdfplumber не установлены. pip install pymupdf")
        return ExtractedDocument.failed_read(exc)
    try:
        blocks = []
        with pdfplumber.open(filepath) as pdf:
            for page_idx, page in enumerate(pdf.pages, start=1):
                text = page.extract_text()
                if text and text.strip():
                    blocks.append(TextBlock(text=text.strip(), page=page_idx))
        if blocks:
            return ExtractedDocument(blocks=tuple(blocks))
        if skip_ocr:
            logger.debug("Нет текстового слоя, OCR пропущен (--no-ocr): %s", filepath.name)
            return ExtractedDocument(blocks=())
        logger.info("Нет текстового слоя в %s — запуск OCR…", filepath.name)
        return document_from_legacy_text(ocr(filepath) if ocr else "")
    except Exception as exc:
        logger.warning("pdfplumber: ошибка чтения %s: %s", filepath.name, exc)
        return ExtractedDocument.failed_read(exc)


def _windows_hidden_popen_kwargs() -> dict[str, Any]:
    """kwargs for subprocess calls without visible console window on Windows."""
    if os.name != "nt":
        return {}
    kwargs: dict[str, Any] = {"creationflags": int(getattr(subprocess, "CREATE_NO_WINDOW", 0) or 0)}
    if hasattr(subprocess, "STARTUPINFO"):
        si = subprocess.STARTUPINFO()
        si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        si.wShowWindow = getattr(subprocess, "SW_HIDE", 0)
        kwargs["startupinfo"] = si
    return kwargs


def _patch_pdf2image_popen_for_windows(pdf2image_module: Any) -> None:
    """Patch pdf2image internal Popen to suppress console flicker on Windows."""
    if os.name != "nt":
        return
    if getattr(pdf2image_module, "_rag_hidden_popen_patched", False):
        return
    original_popen = getattr(pdf2image_module, "Popen", None)
    if original_popen is None:
        return

    def _hidden_popen(*args: Any, **kwargs: Any) -> Any:
        hidden = _windows_hidden_popen_kwargs()
        for key, value in hidden.items():
            kwargs.setdefault(key, value)
        return original_popen(*args, **kwargs)

    pdf2image_module.Popen = _hidden_popen
    pdf2image_module._rag_hidden_popen_patched = True


def _is_poppler_safe_path(path: Path) -> bool:
    """Путь, который pdftoppm/pdfinfo (poppler, Windows) гарантированно откроют.

    pdf2image передаёт путь в кодировке консоли: кириллица, «№», прочие не-ASCII
    символы ломаются (`I/O Error: Couldn't open file ... No error`). Такие файлы
    рендерим через временную копию с ASCII-именем.
    """
    text = str(path)
    try:
        return text.isascii()
    except AttributeError:  # pragma: no cover - Python < 3.7
        return all(ord(ch) < 128 for ch in text)


def _ascii_temp_dir() -> str:
    """Каталог для временных копий PDF: системный temp, а если он не ASCII — %SystemRoot%\\Temp."""
    base = tempfile.gettempdir()
    if _is_poppler_safe_path(Path(base)):
        return base
    if os.name == "nt":
        for candidate in (
            Path(os.environ.get("SystemRoot", r"C:\Windows")) / "Temp",
            Path(r"C:\Temp"),
        ):
            if _is_poppler_safe_path(candidate) and candidate.is_dir() and os.access(candidate, os.W_OK):
                return str(candidate)
    return base


class _PopplerSafePdf:
    """Context manager: путь к PDF, безопасный для poppler (оригинал или ASCII-копия во temp)."""

    def __init__(self, filepath: Path) -> None:
        self._source = Path(filepath)
        self._tmp_dir: str = ""
        self.path: Path = self._source
        self.copied = False

    def __enter__(self) -> Path:
        if _is_poppler_safe_path(self._source) or not self._source.is_file():
            return self._source
        self._tmp_dir = tempfile.mkdtemp(prefix="rag_pdf_", dir=_ascii_temp_dir())
        target = Path(self._tmp_dir) / "source.pdf"
        shutil.copyfile(self._source, target)
        self.path = target
        self.copied = True
        logger.debug("PDF с не-ASCII путём скопирован для poppler: %s -> %s", self._source, target)
        return target

    def __exit__(self, *_exc: Any) -> None:
        if self._tmp_dir:
            shutil.rmtree(self._tmp_dir, ignore_errors=True)
            self._tmp_dir = ""


def _pdf_page_count(filepath: Path, *, poppler_bin: str = "") -> int:
    """Число страниц PDF через pdfinfo (poppler), устойчиво к не-ASCII путям."""
    from pdf2image import pdfinfo_from_path  # type: ignore

    poppler_path = str(poppler_bin or "").strip()
    info_kwargs: dict[str, Any] = {}
    if poppler_path:
        info_kwargs["poppler_path"] = poppler_path
    with _PopplerSafePdf(filepath) as safe_path:
        return int(pdfinfo_from_path(str(safe_path), **info_kwargs).get("Pages") or 0)


def _pdf_render_batches(info: dict, first: int, last: int, batch: int):
    """Keep normal pages at 200 dpi; render oversized sheets individually."""
    large = set()
    for key, value in info.items():
        page = re.fullmatch(r"Page\s+(\d+) size", key)
        if not page and key != "Page size":
            continue
        dims = re.match(r"([\d.]+)\s+x\s+([\d.]+)\s+pts", str(value))
        if dims and max(map(float, dims.groups())) * 200 > _OCR_LONG_EDGE * 72:
            if not page:  # Older pdfinfo gives only the first page size.
                large.update(range(first, last + 1))
            else:
                large.add(int(page[1]))
    start = first
    while start <= last:
        end = start
        if start not in large:
            while end < last and end - start + 1 < batch and end + 1 not in large:
                end += 1
        yield start, end, start in large
        start = end + 1


def _iter_pdf_pages(
    filepath: Path,
    *,
    poppler_bin: str = "",
    batch_pages: int = _DEFAULT_PDF_OCR_BATCH_PAGES,
    first_page: int = 1,
    last_page: int = 0,
) -> Iterator[tuple[int, int, Any]]:
    """Render PDF pages in bounded batches and yield page number, total, image.

    Пути с кириллицей/«№» poppler на Windows не открывает — PDF на время рендера
    копируется во временный файл с ASCII-именем (см. ``_PopplerSafePdf``).
    """
    from pdf2image import convert_from_path, pdfinfo_from_path  # type: ignore

    poppler_path = str(poppler_bin or "").strip()
    info_kwargs: dict[str, Any] = {}
    if poppler_path:
        info_kwargs["poppler_path"] = poppler_path
    with _PopplerSafePdf(filepath) as safe_path:
        # Ask Poppler for individual dimensions, not just page one of a mixed PDF.
        try:
            info = pdfinfo_from_path(str(safe_path), first_page=1, last_page=2147483647, **info_kwargs)
        except TypeError as exc:
            if "unexpected keyword argument" not in str(exc):
                raise
            info = pdfinfo_from_path(str(safe_path), **info_kwargs)
        page_count = int(info.get("Pages") or 0)
        if page_count <= 0:
            return

        pages_per_batch = max(1, int(batch_pages or _DEFAULT_PDF_OCR_BATCH_PAGES))
        range_start = max(1, int(first_page or 1))
        range_end = min(page_count, int(last_page or page_count))
        for batch_start, batch_end, large in _pdf_render_batches(info, range_start, range_end, pages_per_batch):
            convert_kwargs: dict[str, Any] = {
                "dpi": 200,
                "first_page": batch_start,
                "last_page": batch_end,
            }
            if poppler_path:
                convert_kwargs["poppler_path"] = poppler_path
            if large:
                # -scale-to bounds the output before Poppler allocates the raster.
                convert_kwargs["size"] = _OCR_LONG_EDGE
            images = convert_from_path(str(safe_path), **convert_kwargs)
            if len(images) != batch_end - batch_start + 1:
                raise RuntimeError("Incomplete PDF render")
            for offset, page_img in enumerate(images):
                yield batch_start + offset, page_count, page_img


def ocr_pdf(
    filepath: Path,
    *,
    tesseract_cmd: str = "",
    poppler_bin: str = "",
    use_rapid: bool = False,
    raise_on_failure: bool = False,
    batch_pages: int = _DEFAULT_PDF_OCR_BATCH_PAGES,
    rapid_fallback_enabled: bool = True,
    diagnostics: dict[str, Any] | None = None,
) -> str:
    """OCR scanned PDF.

    use_rapid=True  → RapidOCR + DirectML/GPU (AMD/Intel/NVIDIA без CUDA)
    use_rapid=False → Tesseract (default, CPU)
    """
    requested_engine = "rapidocr" if use_rapid else "tesseract"
    if diagnostics is not None:
        diagnostics.update(
            {
                "requested_engine": requested_engine,
                "engine": requested_engine,
                "fallback_used": False,
                "fallback_reason": "",
            }
        )
    if use_rapid:
        try:
            from rag_catalog.core.extractors.ocr_rapid import ocr_pdf_rapid  # noqa: PLC0415
            return ocr_pdf_rapid(filepath, poppler_bin=poppler_bin, batch_pages=batch_pages)
        except Exception as exc:
            if diagnostics is not None:
                diagnostics["fallback_reason"] = str(exc)
            if not rapid_fallback_enabled:
                raise RuntimeError(f"RapidOCR PDF failed for {filepath}: {exc}") from exc
            logger.warning("RapidOCR PDF не удался, fallback на Tesseract: %s", exc)
            if diagnostics is not None:
                diagnostics["engine"] = "tesseract"
                diagnostics["fallback_used"] = True
    try:
        import pdf2image.pdf2image as pdf2image_impl  # type: ignore
        import pytesseract  # type: ignore
    except ImportError as exc:
        logger.warning(
            "pytesseract/pdf2image не установлены. "
            "Установите: pip install pytesseract pdf2image"
        )
        if raise_on_failure:
            raise RuntimeError("pytesseract/pdf2image are unavailable") from exc
        return ""

    try:
        apply_tesseract_runtime(pytesseract, tesseract_cmd)
        _patch_pdf2image_popen_for_windows(pdf2image_impl)
        parts: list[str] = []
        pages_processed = 0
        for page_number, total_pages, page_img in _iter_pdf_pages(
            filepath,
            poppler_bin=poppler_bin,
            batch_pages=batch_pages,
        ):
            pages_processed += 1
            text = pytesseract.image_to_string(page_img, lang="rus+eng")
            chars = len(text.strip())
            if text.strip():
                parts.append(f"Страница: {page_number}\n{text}")
            logger.info(
                "OCR страница %d/%d — %d симв. — %s",
                page_number,
                total_pages,
                chars,
                filepath.name,
            )
        total_chars = sum(len(p) for p in parts)
        if parts:
            logger.info(
                "OCR завершён: %s — %d стр., %d симв.",
                filepath.name,
                pages_processed,
                total_chars,
            )
        else:
            logger.warning("OCR не извлёк текст ни на одной странице: %s", filepath.name)
        return "\n".join(parts)
    except Exception as exc:
        logger.warning("OCR не удался для %s: %s", filepath, exc)
        if raise_on_failure:
            raise RuntimeError(f"Tesseract PDF OCR failed for {filepath}: {exc}") from exc
        return ""


def open_decoded_image(filepath: Path):
    """Force the first decode before handing an image to the OCR engine."""
    from PIL import Image, UnidentifiedImageError

    try:
        image = Image.open(filepath)
        try:
            image.load()
        except Exception:
            image.close()
            raise
        return image
    except UnidentifiedImageError as exc:
        raise UnreadableSourceError("unrecognized image format") from exc
    except OSError as exc:
        # Never turn access, network or filesystem failures into terminal source errors.
        if exc.errno is None and "broken data stream" in str(exc).lower():
            raise UnreadableSourceError("broken image data stream") from exc
        raise


def extract_image(
    filepath: Path,
    *,
    tesseract_cmd: str = "",
    max_pages: int = 50,
    use_rapid: bool = False,
    raise_on_failure: bool = False,
    rapid_fallback_enabled: bool = True,
    diagnostics: dict[str, Any] | None = None,
) -> str:
    """Extract text from an image.

    use_rapid=True  → RapidOCR + DirectML/GPU
    use_rapid=False → Tesseract (default, CPU)
    """
    requested_engine = "rapidocr" if use_rapid else "tesseract"
    if diagnostics is not None:
        diagnostics.update(
            {
                "requested_engine": requested_engine,
                "engine": requested_engine,
                "fallback_used": False,
                "fallback_reason": "",
                "pages": 0,
            }
        )
    if use_rapid:
        try:
            from rag_catalog.core.extractors.ocr_rapid import ocr_image_rapid  # noqa: PLC0415
            return ocr_image_rapid(filepath, max_pages=max_pages, diagnostics=diagnostics)
        except UnreadableSourceError:
            raise
        except Exception as exc:
            if diagnostics is not None:
                diagnostics["fallback_reason"] = str(exc)
            if not rapid_fallback_enabled:
                raise RuntimeError(f"RapidOCR image failed for {filepath}: {exc}") from exc
            logger.warning("RapidOCR image не удался, fallback на Tesseract: %s", exc)
            if diagnostics is not None:
                diagnostics["engine"] = "tesseract"
                diagnostics["fallback_used"] = True
    try:
        import pytesseract  # type: ignore
    except ImportError as exc:
        logger.debug(
            "pytesseract не установлен — OCR изображений недоступен. "
            "Установите: pip install pytesseract"
        )
        if raise_on_failure:
            raise RuntimeError("pytesseract is unavailable") from exc
        return ""
    try:
        import_module("PIL.Image")
    except ImportError as exc:
        logger.debug(
            "Pillow не установлен — OCR изображений недоступен. "
            "Установите: pip install Pillow"
        )
        if raise_on_failure:
            raise RuntimeError("Pillow is unavailable") from exc
        return ""
    try:
        apply_tesseract_runtime(pytesseract, tesseract_cmd)
        parts: list[str] = []
        with open_decoded_image(filepath) as img:
            n_frames: int = getattr(img, "n_frames", 1)
            if n_frames > max_pages:
                logger.warning(
                    "Изображение %s содержит %d кадров — обрабатываем только первые %d "
                    "(MAX_IMAGE_PAGES). Остальные пропущены.",
                    filepath.name,
                    n_frames,
                    max_pages,
                )
                n_frames = max_pages
            if diagnostics is not None:
                diagnostics["pages"] = n_frames
            for frame_idx in range(n_frames):
                if n_frames > 1:
                    img.seek(frame_idx)
                    frame = img.copy()
                else:
                    frame = img
                if frame.mode not in ("RGB", "L", "RGBA"):
                    frame = frame.convert("RGB")
                page_text = pytesseract.image_to_string(frame, lang="rus+eng").strip()
                if page_text:
                    parts.append(page_text)
                logger.info(
                    "OCR %s стр.%d/%d: %d симв.",
                    filepath.name,
                    frame_idx + 1,
                    n_frames,
                    len(page_text),
                )
        result = "\n".join(parts).strip()
        if result:
            logger.info("OCR завершён: %s — %d симв., %d стр.", filepath.name, len(result), n_frames)
        else:
            logger.warning("OCR не извлёк текст: %s", filepath.name)
        return result
    except Exception as exc:
        logger.warning("OCR изображения не удался для %s: %s", filepath, exc)
        if raise_on_failure:
            if isinstance(exc, UnreadableSourceError):
                raise
            raise RuntimeError(f"Tesseract image OCR failed for {filepath}: {exc}") from exc
        return ""


# ─── document metadata extraction ────────────────────────────────────────────

_OOXML_CORE_NS = {
    "cp": "http://schemas.openxmlformats.org/package/2006/metadata/core-properties",
    "dc": "http://purl.org/dc/elements/1.1/",
    "dcterms": "http://purl.org/dc/terms/",
}
_W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"


def _read_ooxml_core(zf: ZipFile) -> dict[str, str]:
    """Parse docProps/core.xml from an Office Open XML ZIP archive."""
    try:
        with zf.open("docProps/core.xml") as fh:
            root = ElementTree.parse(fh).getroot()
    except (KeyError, ElementTree.ParseError):
        return {}

    def _t(tag: str) -> str:
        el = root.find(tag, _OOXML_CORE_NS)
        return (el.text or "").strip() if el is not None else ""

    return {
        "creator": _t("dc:creator"),
        "last_editor": _t("cp:lastModifiedBy"),
        "doc_created": _t("dcterms:created")[:10],
    }


def _docx_top_editor(zf: ZipFile) -> str:
    """Return the author with the most tracked-change events (w:ins / w:del) in document.xml."""
    try:
        with zf.open("word/document.xml") as fh:
            counts: dict[str, int] = {}
            for _ev, elem in ElementTree.iterparse(fh, events=("start",)):
                if elem.tag in (f"{{{_W_NS}}}ins", f"{{{_W_NS}}}del"):
                    author = elem.attrib.get(f"{{{_W_NS}}}author", "").strip()
                    if author:
                        counts[author] = counts.get(author, 0) + 1
                elem.clear()
        return max(counts, key=lambda k: counts[k]) if counts else ""
    except Exception:
        return ""


def _parse_pdf_date(raw: str) -> str:
    """Convert PDF date string D:YYYYMMDDHHmmss... → YYYY-MM-DD."""
    s = raw.lstrip("Dd:")
    if len(s) >= 8:
        try:
            return f"{s[0:4]}-{s[4:6]}-{s[6:8]}"
        except Exception:
            pass
    return ""


def _pdf_properties(meta: dict) -> dict[str, str]:
    return {
        "doc_author": str(meta.get("author") or "").strip(),
        "doc_created": _parse_pdf_date(str(meta.get("creationDate") or "")),
        "doc_last_editor": "",
        "doc_top_editor": "",
    }


def extract_doc_meta(filepath: Path) -> dict[str, str]:
    """Extract author metadata from document properties.

    Returned keys (all str, empty when unavailable):
      doc_author      — original creator (dc:creator / PDF Author)
      doc_last_editor — last person to save (cp:lastModifiedBy)
      doc_top_editor  — most-frequent tracked-change author (DOCX only)
      doc_created     — document internal creation date YYYY-MM-DD
    """
    ext = filepath.suffix.lower()
    out: dict[str, str] = {
        "doc_author": "",
        "doc_last_editor": "",
        "doc_top_editor": "",
        "doc_created": "",
    }
    if ext in {".docx", ".xlsx", ".xlsm", ".pptx", ".ppsx"}:
        try:
            with ZipFile(filepath, "r") as zf:
                core = _read_ooxml_core(zf)
                out["doc_author"] = core.get("creator", "")
                out["doc_last_editor"] = core.get("last_editor", "")
                out["doc_created"] = core.get("doc_created", "")
                if ext == ".docx":
                    out["doc_top_editor"] = _docx_top_editor(zf)
        except Exception as exc:
            logger.debug("Метаданные %s: %s", filepath.name, exc)
    elif ext == ".pdf":
        try:
            return _pdf_properties(pdf_reader.metadata(filepath))
        except Exception as exc:
            logger.debug("Метаданные PDF %s: %s", filepath.name, exc)
    return out
