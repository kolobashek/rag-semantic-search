"""
ocr_pdfs.py — OCR-проход по сканированным PDF в RAG-каталоге.

Алгоритм:
  1. Подключается к Qdrant и находит PDF-файлы с пустым/коротким текстом
     (индексированные ранее с флагом --no-ocr).
  2. Помечает найденные state-записи для переиндексации, сохраняя identity.
  3. Запускает index_rag.py с полной заменой старых векторов и включённым OCR.

Требования:
    pip install pytesseract pdf2image pymupdf
    Tesseract OCR: https://github.com/UB-Mannheim/tesseract/wiki
    Poppler (для pdf2image): https://github.com/oschwartz10612/poppler-windows

Вариант без системного PATH:
    tools/tesseract/tesseract.exe
    tools/poppler/Library/bin

Запуск:
    python ocr_pdfs.py
    python ocr_pdfs.py --url http://localhost:6333 --min-text-len 100
    python ocr_pdfs.py --dry-run   # показать файлы без запуска OCR
"""

import argparse
import logging
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

from ._platform_compat import apply_windows_platform_workarounds

apply_windows_platform_workarounds()

from . import pdf_reader
from .distributions import is_distribution_path, is_distribution_source
from .embedding_collections import resolve_embedding_collection_name
from .index_state_db import IndexStateDB
from .log_history import install_env_log_handler
from .rag_core import load_config
from .telemetry_db import TelemetryDB

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
install_env_log_handler()
logger = logging.getLogger(__name__)

# ──────────────────────────── константы ─────────────────────────────────────

PROJECT_ROOT = Path(__file__).resolve().parents[3]

# PDF с текстом короче этого порога считается сканом (нет полезного текста)
DEFAULT_MIN_TEXT_LEN = 50
OCR_IMAGE_EXTENSIONS = frozenset({".png", ".jpg", ".jpeg", ".bmp", ".gif", ".tiff", ".tif", ".webp"})
OCR_CAPABLE_EXTENSIONS = frozenset({".pdf", *OCR_IMAGE_EXTENSIONS})


def _windows_detached_creationflags() -> int:
    flags = 0
    for name in ("CREATE_NO_WINDOW", "DETACHED_PROCESS", "CREATE_NEW_PROCESS_GROUP", "CREATE_BREAKAWAY_FROM_JOB"):
        flags |= int(getattr(subprocess, name, 0) or 0)
    return flags


def _is_process_alive(pid: int) -> bool:
    from .process_status import process_is_alive
    return process_is_alive(pid)


def _effective_workers(requested: int) -> int:
    """workers<=0 трактуем как auto-подбор."""
    if int(requested or 0) > 0:
        return max(1, min(32, int(requested)))
    cpu = max(1, int(os.cpu_count() or 1))
    return max(1, min(4, max(1, cpu // 2)))


def _effective_ocr_workers(requested: int, engine: str) -> int:
    # RapidOCR owns one shared ONNX/DirectML engine and serializes calls with a
    # semaphore. Extra index workers only wait inside the outer file timeout.
    if str(engine or "").strip().lower() == "rapidocr":
        return 1
    return _effective_workers(requested)


def _estimate_ocr_work(path: str) -> tuple[int, int]:
    """Return an inexpensive (page/frame count, input bytes) estimate."""
    filepath = Path(path)
    try:
        size_bytes = int(filepath.stat().st_size)
    except OSError:
        size_bytes = 0
    pages = 1
    try:
        suffix = filepath.suffix.lower()
        if suffix == ".pdf":
            pages = max(1, pdf_reader.page_count(filepath))
        elif suffix in OCR_IMAGE_EXTENSIONS:
            from PIL import Image  # noqa: PLC0415

            with Image.open(filepath) as image:
                pages = max(1, int(getattr(image, "n_frames", 1) or 1))
    except Exception:
        pages = 1
    return pages, size_bytes


def _iter_candidate_batches(
    paths: List[str],
    *,
    max_files: int,
    max_pages: int,
    max_input_bytes: int,
) -> Iterator[tuple[List[str], tuple[int, int]]]:
    """Yield bounded batches without pre-scanning the entire network catalog."""
    current: List[str] = []
    current_pages = 0
    current_bytes = 0
    for path in paths:
        pages, size_bytes = _estimate_ocr_work(path)
        exceeds = bool(current) and (
            len(current) >= max_files
            or current_pages + pages > max_pages
            or current_bytes + size_bytes > max_input_bytes
        )
        if exceeds:
            yield current, (current_pages, current_bytes)
            current = []
            current_pages = 0
            current_bytes = 0
        current.append(path)
        current_pages += pages
        current_bytes += size_bytes
    if current:
        yield current, (current_pages, current_bytes)


def _build_candidate_batches(
    paths: List[str],
    *,
    max_files: int,
    max_pages: int,
    max_input_bytes: int,
) -> tuple[List[List[str]], List[tuple[int, int]]]:
    """Materialize bounded batches for diagnostics and focused tests."""
    materialized = list(
        _iter_candidate_batches(
            paths,
            max_files=max_files,
            max_pages=max_pages,
            max_input_bytes=max_input_bytes,
        )
    )
    return [batch for batch, _work in materialized], [work for _batch, work in materialized]


def _require_gpu_ocr_runtime(engine: str, *, require_gpu: bool) -> None:
    if not require_gpu:
        return
    if str(engine or "").strip().lower() != "rapidocr":
        raise ValueError("--require-gpu поддерживается только с --ocr-engine rapidocr")
    from .extractors.ocr_rapid import gpu_ocr_available  # noqa: PLC0415

    if not gpu_ocr_available():
        raise RuntimeError(
            "RapidOCR GPU preflight failed: rapidocr_onnxruntime или "
            "DirectML/DmlExecutionProvider недоступен"
        )


# ─────────────────────────── Qdrant helpers ──────────────────────────────────

def find_state_db_ocr_candidates(state_dir: Path, *, small_pdf_mb: float = 2.0) -> List[str]:
    """Return OCR-capable paths that still need recognition or content indexing."""
    db_path = Path(state_dir) / "index_state.db"
    if not db_path.exists():
        return []
    min_size = max(0, int(float(small_pdf_mb or 2.0) * 1_048_576))
    try:
        with sqlite3.connect(str(db_path), timeout=30.0) as conn:
            conn.row_factory = sqlite3.Row
            placeholders = ",".join("?" for _ in OCR_CAPABLE_EXTENSIONS)
            rows = conn.execute(
                f"""
                SELECT full_path, extension, size_bytes, stage, status, indexed_stage
                FROM state_entries
                WHERE lower(extension) IN ({placeholders})
                ORDER BY size_bytes DESC, updated_at DESC, full_path
                """,
                tuple(sorted(OCR_CAPABLE_EXTENSIONS)),
            ).fetchall()
    except sqlite3.Error as exc:
        logger.warning("Не удалось прочитать OCR-кандидатов из state DB: %s", exc)
        return []
    paths: List[str] = []
    seen: set[str] = set()
    for row in rows:
        path = str(row["full_path"] or "").strip()
        ext = str(row["extension"] or "").lower()
        status = str(row["status"] or "")
        if status == "unreadable":
            continue
        needs_content = (
            str(row["stage"] or "") != "content"
            or status in {"empty", "error", "deferred_ocr"}
            or str(row["indexed_stage"] or "") in {"", "metadata", "small"}
        )
        explicitly_deferred = status == "deferred_ocr"
        eligible_pdf = ext == ".pdf" and int(row["size_bytes"] or 0) >= min_size and needs_content
        eligible_image = ext in OCR_IMAGE_EXTENSIONS and needs_content
        if path and path not in seen and (explicitly_deferred or eligible_pdf or eligible_image):
            seen.add(path)
            paths.append(path)
    return paths


def _state_entry_still_needs_ocr(conn: sqlite3.Connection, path: str) -> bool:
    row = conn.execute(
        """
        SELECT stage, indexed_stage, status
        FROM state_entries
        WHERE full_path=?
        """,
        (path,),
    ).fetchone()
    if row is None:
        return False
    stage = str(row["stage"] or "")
    indexed_stage = str(row["indexed_stage"] or "")
    status = str(row["status"] or "")
    if status == "unreadable":
        return False
    return stage != "content" or status in {"empty", "error"} or indexed_stage in {"", "metadata", "small"}


def find_pending_ocr_candidates_from_runtime(state_dir: Path, runtime_dir: Path) -> List[str]:
    """Recover unfinished OCR candidates that still belong to the current state DB."""
    db_path = Path(state_dir) / "index_state.db"
    if not db_path.exists() or not Path(runtime_dir).exists():
        return []
    candidate_files = sorted(Path(runtime_dir).glob("ocr_candidates_*.txt"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not candidate_files:
        return []
    paths: List[str] = []
    seen: set[str] = set()
    try:
        with sqlite3.connect(str(db_path), timeout=30.0) as conn:
            conn.row_factory = sqlite3.Row
            for candidate_file in candidate_files:
                for line in candidate_file.read_text(encoding="utf-8", errors="replace").splitlines():
                    path = line.strip()
                    if not path or path in seen:
                        continue
                    seen.add(path)
                    if _state_entry_still_needs_ocr(conn, path):
                        paths.append(path)
    except (OSError, sqlite3.Error) as exc:
        logger.warning("Не удалось восстановить OCR-кандидатов из runtime: %s", exc)
        return []
    return paths


def _payload_schema_field_names(collection_info: Any) -> set[str]:
    schema = getattr(collection_info, "payload_schema", None) or {}
    if isinstance(schema, dict):
        return {str(key) for key in schema.keys()}
    try:
        return {str(key) for key in schema}
    except Exception:
        return set()


def ensure_ocr_payload_indexes(client: Any, collection: str, *, collection_info: Any = None, timeout_sec: int = 300) -> None:
    """Ensure Qdrant can filter OCR candidate scans without full collection walks."""
    try:
        from qdrant_client.models import PayloadSchemaType
    except ImportError:
        return

    try:
        info = collection_info if collection_info is not None else client.get_collection(collection)
        indexed_fields = _payload_schema_field_names(info)
    except Exception as exc:
        logger.warning("Не удалось проверить payload-index Qdrant для OCR: %s", exc)
        return

    queued_fields: set[str] = set()
    for field_name in ("type", "extension"):
        if field_name in indexed_fields:
            continue
        try:
            logger.info("Ставлю в очередь payload-index Qdrant для OCR: %s=keyword", field_name)
            client.create_payload_index(
                collection_name=collection,
                field_name=field_name,
                field_schema=PayloadSchemaType.KEYWORD,
                wait=False,
                timeout=min(60, max(5, int(timeout_sec or 300))),
            )
            queued_fields.add(field_name)
        except Exception as exc:
            logger.warning(
                "Не удалось создать payload-index Qdrant для поля %s: %s. OCR-поиск продолжится медленным scan.",
                field_name,
                exc,
            )

    if not queued_fields:
        return

    deadline = time.monotonic() + max(300, int(timeout_sec or 300), 1800)
    pending = set(queued_fields)
    while pending and time.monotonic() < deadline:
        time.sleep(5)
        try:
            indexed_fields = _payload_schema_field_names(client.get_collection(collection))
        except Exception as exc:
            logger.debug("Ожидание payload-index Qdrant для OCR: %s", exc)
            continue
        pending = {field for field in queued_fields if field not in indexed_fields}

    if pending:
        logger.warning(
            "Payload-index Qdrant для OCR ещё не готов: %s. OCR-поиск продолжится, но может быть медленным.",
            ", ".join(sorted(pending)),
        )
    else:
        logger.info("Payload-index Qdrant для OCR готов: %s", ", ".join(sorted(queued_fields)))


def find_scanned_pdfs(
    qdrant_url: str,
    collection: str,
    min_text_len: int,
    scroll_limit: int = 1000,
    qdrant_timeout_sec: int = 60,
    scroll_retries: int = 4,
) -> List[str]:
    """
    Найти пути PDF-файлов без полезного текстового содержимого в Qdrant.

    Алгоритм:
      1. Собираем все full_path из записей file_metadata с extension=.pdf.
      2. Собираем все full_path из записей pdf_content (файлы с реальным текстом).
         Дополнительно проверяем длину текста в контентных чанках — если суммарно
         мало символов, файл также считается сканом.
      3. PDF без ни одного контентного чанка (или с суммарным текстом < min_text_len)
         — кандидаты на OCR.

    ВАЖНО: поле "text" в записях file_metadata содержит строку вида
    "Файл: X | Путь: Y | Расширение: .pdf" — оно всегда короткое и НЕ отражает
    наличие текстового слоя. Для определения скана используем только pdf_content.

    Возвращает список full_path файлов для OCR.
    """
    try:
        from qdrant_client.models import FieldCondition, Filter, MatchValue

        from .qdrant_connection import create_qdrant_client
    except ImportError:
        logger.error("qdrant-client не установлен. pip install qdrant-client")
        return []

    try:
        if qdrant_url:
            client = create_qdrant_client(
                url=qdrant_url,
                timeout=max(5, int(qdrant_timeout_sec or 60)),
            )
        else:
            from .rag_core import load_config as _lc
            cfg = _lc()
            client = create_qdrant_client(
                path=str(cfg["qdrant_db_path"]),
                timeout=max(5, int(qdrant_timeout_sec or 60)),
            )
        collection_info = client.get_collection(collection)
        ensure_ocr_payload_indexes(
            client,
            collection,
            collection_info=collection_info,
            timeout_sec=max(5, int(qdrant_timeout_sec or 60)),
        )
    except Exception as exc:
        logger.error("Не удалось подключиться к Qdrant: %s", exc)
        return []

    def _scroll_all(flt: "Filter") -> List[Dict[str, Any]]:
        """Прокрутить всю коллекцию с заданным фильтром."""
        results: List[Dict[str, Any]] = []
        offset: Optional[Any] = None
        while True:
            for attempt in range(max(1, int(scroll_retries or 1))):
                try:
                    records, offset = client.scroll(
                        collection_name=collection,
                        scroll_filter=flt,
                        limit=scroll_limit,
                        offset=offset,
                        with_payload=True,
                        with_vectors=False,
                        timeout=max(5, int(qdrant_timeout_sec or 60)),
                    )
                    break
                except Exception as exc:
                    if attempt >= max(1, int(scroll_retries or 1)) - 1:
                        logger.error("Ошибка прокрутки коллекции: %s", exc)
                        return results
                    backoff_s = min(8, 2 ** attempt)
                    logger.warning(
                        "Прокрутка коллекции временно не удалась (%s). Повтор через %ss (%d/%d)…",
                        exc,
                        backoff_s,
                        attempt + 1,
                        max(1, int(scroll_retries or 1)),
                    )
                    time.sleep(backoff_s)
            results.extend(records)
            if not offset:
                break
        return results

    # ── Шаг 1: все PDF файлы по метаданным ─────────────────────────────
    logger.info("Шаг 1/2: Сбор PDF-метаданных из коллекции '%s'…", collection)
    meta_records = _scroll_all(Filter(must=[
        FieldCondition(key="type",      match=MatchValue(value="file_metadata")),
        FieldCondition(key="extension", match=MatchValue(value=".pdf")),
    ]))
    all_pdf_paths: Dict[str, str] = {}  # full_path → full_path (дедупликация)
    for rec in meta_records:
        p = rec.payload or {}
        fp = p.get("full_path") or p.get("path") or ""
        if fp:
            all_pdf_paths[fp] = fp

    logger.info("  Всего PDF в индексе: %d", len(all_pdf_paths))

    if not all_pdf_paths:
        return []

    # ── Шаг 2: PDF с реальным текстовым содержимым ──────────────────────
    logger.info("Шаг 2/2: Сбор текстовых чанков pdf_content…")
    content_records = _scroll_all(Filter(must=[
        FieldCondition(key="type", match=MatchValue(value="pdf_content")),
    ]))

    # Суммируем длину текста по каждому full_path
    content_text_len: Dict[str, int] = {}
    for rec in content_records:
        p = rec.payload or {}
        fp = p.get("full_path") or p.get("path") or ""
        if not fp:
            continue
        text = p.get("text", "") or ""
        content_text_len[fp] = content_text_len.get(fp, 0) + len(text.strip())

    # ── Шаг 3: PDF без контента или с слишком коротким текстом ──────────
    scanned: List[str] = []
    for fp in all_pdf_paths:
        total_len = content_text_len.get(fp, 0)
        if total_len < min_text_len:
            scanned.append(fp)

    logger.info(
        "Найдено сканированных PDF (суммарный текст < %d симв.): %d",
        min_text_len, len(scanned),
    )
    return scanned


# ─────────────────────────── state helpers ───────────────────────────────────

def remove_from_state_db(state_db_path: Path, file_paths: List[str]) -> int:
    """Удалить записи указанных файлов из SQLite state БД."""
    if not state_db_path.exists():
        raise FileNotFoundError(
            f"SQLite state БД не найдена: {state_db_path}. "
            "Сначала запустите index_rag для инициализации и миграции state."
        )
    state_db = IndexStateDB(str(state_db_path))
    removed = state_db.delete_entries(file_paths)
    logger.info("Удалено записей из state БД: %d", removed)
    return removed


def mark_for_reindex_in_state_db(state_db_path: Path, file_paths: List[str]) -> int:
    """Mark OCR candidates without deleting identity needed to replace vectors."""
    if not state_db_path.exists():
        raise FileNotFoundError(
            f"SQLite state БД не найдена: {state_db_path}. "
            "Сначала запустите index_rag для инициализации и миграции state."
        )
    state_db = IndexStateDB(str(state_db_path))
    marked = state_db.update_stage_for_paths(file_paths, stage="metadata")
    logger.info("Помечено state-записей для OCR-переиндексации: %d", marked)
    return marked


# ─────────────────────────── main ────────────────────────────────────────────

def main() -> int:
    cfg = load_config()

    parser = argparse.ArgumentParser(
        description="OCR-проход по сканированным PDF в RAG-каталоге",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Примеры:\n"
            "  python ocr_pdfs.py\n"
            "  python ocr_pdfs.py --url http://localhost:6333\n"
            "  python ocr_pdfs.py --min-text-len 200 --dry-run\n"
        ),
    )
    parser.add_argument(
        "--url",
        default=cfg.get("qdrant_url", ""),
        dest="qdrant_url",
        help="URL Qdrant-сервера (по умолчанию из config.json)",
    )
    parser.add_argument(
        "--collection",
        default=cfg["collection_name"],
        help="Имя коллекции Qdrant",
    )
    parser.add_argument(
        "--state",
        default=cfg["qdrant_db_path"],
        dest="state_dir",
        help="Папка с index_state.db",
    )
    parser.add_argument(
        "--min-text-len",
        type=int,
        default=DEFAULT_MIN_TEXT_LEN,
        help=f"Минимальная длина текста (по умолчанию {DEFAULT_MIN_TEXT_LEN}); "
             "PDF с текстом короче считается сканом",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Показать список файлов для OCR, не запускать индексатор",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=int(cfg.get("index_read_workers", 4)),
        help="Количество рабочих потоков для индексатора (по умолчанию index_read_workers из config.json)",
    )
    parser.add_argument(
        "--scroll-limit",
        type=int,
        default=int(cfg.get("qdrant_scroll_limit", 256) or 256),
        help="Размер страницы при scroll в Qdrant (по умолчанию qdrant_scroll_limit из config.json)",
    )
    parser.add_argument(
        "--qdrant-timeout",
        type=int,
        default=int(cfg.get("qdrant_timeout_sec", 60) or 60),
        help="Таймаут запросов к Qdrant в секундах (по умолчанию qdrant_timeout_sec из config.json)",
    )
    parser.add_argument(
        "--scroll-retries",
        type=int,
        default=4,
        help="Число повторов scroll-запросов к Qdrant при временных ошибках/таймаутах",
    )
    parser.add_argument(
        "--ocr-engine",
        default=str(cfg.get("ocr_engine") or "tesseract"),
        dest="ocr_engine",
        choices=("tesseract", "rapidocr"),
        help="OCR движок: tesseract (CPU, по умолчанию) или rapidocr (GPU/DirectML)",
    )
    parser.add_argument(
        "--require-gpu",
        action="store_true",
        help="Для RapidOCR требовать DirectML и завершаться до изменения state, если GPU недоступен.",
    )
    parser.add_argument(
        "--max-files-per-process",
        type=int,
        default=int(cfg.get("ocr_rapid_files_per_process", 0) or 0),
        help=(
            "Максимум файлов в одном дочернем index_rag. "
            "Для RapidOCR значение <= 0 автоматически ограничивается 100 файлами, "
            "чтобы DirectML освобождал память между партиями."
        ),
    )
    parser.add_argument(
        "--max-pages-per-process",
        type=int,
        default=int(cfg.get("ocr_rapid_pages_per_process", 0) or 0),
        help="Максимальная оценка страниц/кадров в одном дочернем RapidOCR процессе (авто: 500).",
    )
    parser.add_argument(
        "--max-input-mb-per-process",
        type=int,
        default=int(cfg.get("ocr_rapid_input_mb_per_process", 0) or 0),
        help="Максимальный суммарный размер исходных файлов в дочернем RapidOCR процессе (авто: 512 МБ).",
    )
    args = parser.parse_args()
    args.collection = resolve_embedding_collection_name(
        args.collection,
        str(cfg.get("embedding_model") or ""),
        enabled=bool(cfg.get("embedding_collection_versioning", False)),
        suffix=str(cfg.get("embedding_collection_suffix") or ""),
    )
    workers_effective = _effective_ocr_workers(int(args.workers or 0), str(args.ocr_engine or "tesseract"))
    try:
        _require_gpu_ocr_runtime(str(args.ocr_engine or "tesseract"), require_gpu=bool(args.require_gpu))
    except (RuntimeError, ValueError) as exc:
        logger.error("%s", exc)
        return 2

    # ── Инициализация телеметрии ─────────────────────────────────────────────
    telemetry_path = (cfg.get("telemetry_db_path") or "").strip()
    if not telemetry_path:
        telemetry_path = str(Path(args.state_dir) / "rag_telemetry.db")
    telemetry = TelemetryDB(telemetry_path)

    running_ocr_rows = telemetry.fetch_dicts(
        "SELECT * FROM ocr_runs WHERE status='running' ORDER BY ts_started DESC LIMIT 20"
    )
    live_ocr = next(
        (row for row in running_ocr_rows if _is_process_alive(int(row.get("worker_pid") or 0))),
        None,
    )
    if live_ocr:
        logger.warning(
            "Найден активный OCR-проход (PID %s, run_id=%s). Новый проход не запущен.",
            int(live_ocr.get("worker_pid") or 0),
            str(live_ocr.get("ocr_run_id") or ""),
        )
        return 2
    recovered_ocr_runs = telemetry.finalize_running_ocr_runs(
        status="cancelled",
        note="recovered_dead_worker_before_ocr_start",
        skip_alive_pids=True,
    )
    if recovered_ocr_runs:
        logger.warning("Восстановлено зависших OCR-run с мёртвыми PID: %d", recovered_ocr_runs)

    # Не запускаем OCR-проход поверх уже активной индексации, т.к. OCR внутри
    # сам запускает index_rag (stage=large).
    active_index = telemetry.get_active_index_run() if hasattr(telemetry, "get_active_index_run") else None
    if active_index:
        live_pid = int(active_index.get("worker_pid") or 0)
        if _is_process_alive(live_pid):
            logger.warning(
                "Найдена активная индексация (PID %s). OCR-проход пропущен, чтобы не запускать параллельный index_rag.",
                live_pid,
            )
            return 2

    # ── Создать запись OCR-прохода до долгого scan Qdrant ────────────────────
    ocr_start_time = datetime.now(timezone.utc).isoformat()
    ocr_run_id = telemetry.start_ocr_run(
        collection_name=args.collection,
        found_scanned=0,
        note=f"searching_scanned_pdfs min_text_len={args.min_text_len}",
        worker_pid=os.getpid(),
    )
    logger.info("OCR run_id: %s", ocr_run_id)

    # ── 1. Найти кандидаты на OCR ────────────────────────────────────────────
    scanned = find_state_db_ocr_candidates(
        Path(args.state_dir),
        small_pdf_mb=float(cfg.get("small_pdf_mb") or 2.0),
    )
    recovered = find_pending_ocr_candidates_from_runtime(Path(args.state_dir), PROJECT_ROOT / "runtime")
    if recovered:
        merged: List[str] = []
        seen_paths: set[str] = set()
        for path in [*scanned, *recovered]:
            if path not in seen_paths:
                seen_paths.add(path)
                merged.append(path)
        scanned = merged
        logger.info("Восстановлено OCR-кандидатов из runtime: %d", len(recovered))
    if scanned:
        logger.info(
            "Быстрый список OCR-кандидатов из state DB (deferred PDF/images и PDF >= %g МБ без content): %d",
            float(cfg.get("small_pdf_mb") or 2.0),
            len(scanned),
        )
    else:
        scanned = find_scanned_pdfs(
            qdrant_url=args.qdrant_url,
            collection=args.collection,
            min_text_len=args.min_text_len,
            scroll_limit=max(50, int(args.scroll_limit or 256)),
            qdrant_timeout_sec=max(5, int(args.qdrant_timeout or 60)),
            scroll_retries=max(1, int(args.scroll_retries or 1)),
        )

    # Legacy state, pending batches and Qdrant can all predate the Cloud-only root.
    # Filter before estimating batches, which opens the source PDFs and images.
    catalog = cfg.get("catalog_path") or ""
    scanned = [path for path in scanned if not is_distribution_source(path, catalog) and not is_distribution_path(path)]
    if not scanned:
        logger.info("Файлы, требующие OCR, не найдены.")
        telemetry.finish_ocr_run(
            ocr_run_id=ocr_run_id,
            status="completed",
            processed_pdfs=0,
            note="no_scanned_pdfs",
        )
        return 0

    telemetry.update_ocr_progress(
        ocr_run_id=ocr_run_id,
        found_scanned=len(scanned),
        note=f"min_text_len={args.min_text_len}",
    )

    logger.info("")
    logger.info("Файлы для OCR (%d):", len(scanned))
    for fp in scanned[:20]:
        logger.info("  %s", fp)
    if len(scanned) > 20:
        logger.info("  … и ещё %d файлов", len(scanned) - 20)

    if args.dry_run:
        logger.info("--dry-run: индексатор не запущен.")
        telemetry.finish_ocr_run(
            ocr_run_id=ocr_run_id,
            status="completed",
            processed_pdfs=0,
            note=f"dry_run found_scanned={len(scanned)}",
        )
        return 0

    # ── 2. Пометить state, сохранив identity для удаления старых векторов ────
    state_db_path = Path(args.state_dir) / "index_state.db"
    try:
        marked = mark_for_reindex_in_state_db(state_db_path, scanned)
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        telemetry.finish_ocr_run(
            ocr_run_id=ocr_run_id,
            status="failed",
            note=str(exc),
        )
        return 1

    telemetry.update_ocr_progress(
        ocr_run_id=ocr_run_id,
        note=f"state_entries_marked={marked}",
    )
    candidates_file = PROJECT_ROOT / "runtime" / f"ocr_candidates_{ocr_run_id}.txt"
    candidates_file.parent.mkdir(parents=True, exist_ok=True)
    candidates_file.write_text("\n".join(scanned) + "\n", encoding="utf-8", errors="replace")

    # ── 3. Запустить index_rag как модуль (устойчиво к относительным импортам) ──
    base_cmd = [sys.executable, "-u", "-m", "rag_catalog.core.index_rag"]

    if cfg.get("catalog_path"):
        base_cmd += ["--catalog", cfg["catalog_path"]]
    if args.qdrant_url:
        base_cmd += ["--url", args.qdrant_url]
    else:
        base_cmd += ["--db", cfg["qdrant_db_path"]]
    base_cmd += [
        "--collection", args.collection,
        "--workers",    str(workers_effective),
        "--stage",      "large",  # сканированные PDF — этап large
        "--force-ocr",
        "--force-replace-for", ",".join(sorted(OCR_CAPABLE_EXTENSIONS)),
        # НЕТ --no-ocr: OCR включён
    ]
    if str(args.ocr_engine or "tesseract").strip().lower() == "rapidocr":
        base_cmd += ["--ocr-engine", "rapidocr"]
    if args.require_gpu:
        base_cmd += ["--no-ocr-fallback"]

    is_rapidocr = str(args.ocr_engine or "tesseract").strip().lower() == "rapidocr"
    files_per_process = int(args.max_files_per_process or 0)
    if files_per_process <= 0:
        files_per_process = 100 if is_rapidocr else len(scanned)
    files_per_process = max(1, files_per_process)
    pages_per_process = int(args.max_pages_per_process or 0)
    if pages_per_process <= 0:
        pages_per_process = 500 if is_rapidocr else 2**31 - 1
    input_mb_per_process = int(args.max_input_mb_per_process or 0)
    if input_mb_per_process <= 0:
        input_mb_per_process = 512 if is_rapidocr else 2**31 - 1
    logger.info("")
    logger.info("=" * 60)
    logger.info("Запуск OCR-прохода…")
    logger.info(
        "Лимиты дочернего процесса: %d файлов, %d страниц, %d МБ",
        files_per_process,
        pages_per_process,
        input_mb_per_process,
    )
    logger.info("Базовая команда: %s", " ".join(base_cmd))
    logger.info("(Это может занять несколько часов — ~5–30 сек на страницу OCR)")
    logger.info("=" * 60)
    logger.info("")

    def _actual_processed_count() -> int:
        """Read the real processed_files count from index_stage_progress (large stage)."""
        try:
            rows = telemetry.fetch_dicts(
                """SELECT COALESCE(SUM(processed_files), 0) AS processed_files
                   FROM index_stage_progress
                   WHERE stage='large' AND ts_started >= ?""",
                (ocr_start_time,),
            )
            if rows:
                return int(rows[0].get("processed_files") or 0)
        except Exception:
            pass
        return 0

    try:
        run_kwargs: Dict[str, Any] = {"check": False}
        if os.name == "nt":
            # CREATE_NO_WINDOW suppresses console popup; no DETACHED_PROCESS so that
            # stdout/stderr are inherited from this process (→ ocr.log).
            run_kwargs["creationflags"] = int(getattr(subprocess, "CREATE_NO_WINDOW", 0) or 0)
        exit_code = 0
        batch_iterator = _iter_candidate_batches(
            scanned,
            max_files=files_per_process,
            max_pages=max(1, pages_per_process),
            max_input_bytes=max(1, input_mb_per_process) * 1_048_576,
        )
        for batch_number, (batch, work) in enumerate(
            batch_iterator,
            start=1,
        ):
            batch_file = candidates_file.with_name(
                f"{candidates_file.stem}_part{batch_number:04d}{candidates_file.suffix}"
            )
            batch_file.write_text("\n".join(batch) + "\n", encoding="utf-8", errors="replace")
            cmd = [*base_cmd, "--only-paths-file", str(batch_file)]
            logger.info(
                "OCR-партия %d: %d файлов, ~%d страниц, %.1f МБ (%s)",
                batch_number,
                len(batch),
                work[0],
                work[1] / 1_048_576,
                batch_file.name,
            )
            result = subprocess.run(cmd, **run_kwargs)
            exit_code = int(result.returncode or 0)
            if exit_code != 0:
                logger.error("OCR-партия %d завершилась с кодом %d", batch_number, exit_code)
                break
            telemetry.update_ocr_progress(
                ocr_run_id=ocr_run_id,
                note=f"batch={batch_number} processed={_actual_processed_count()}",
            )
        status = "completed" if exit_code == 0 else "failed"
        telemetry.finish_ocr_run(
            ocr_run_id=ocr_run_id,
            status=status,
            processed_pdfs=_actual_processed_count(),
            note=f"exit_code={exit_code}",
        )
        return exit_code
    except KeyboardInterrupt:
        logger.info("OCR прерван пользователем (Ctrl+C)")
        telemetry.finish_ocr_run(
            ocr_run_id=ocr_run_id,
            status="cancelled",
            processed_pdfs=_actual_processed_count(),
            note="interrupted by user",
        )
        return 0
    except Exception as exc:
        logger.error("Ошибка запуска индексатора: %s", exc)
        telemetry.finish_ocr_run(
            ocr_run_id=ocr_run_id,
            status="failed",
            processed_pdfs=_actual_processed_count(),
            note=str(exc),
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
