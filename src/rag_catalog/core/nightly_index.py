"""Bounded profile for unattended catalogue updates."""
from datetime import datetime
from pathlib import Path
import time
import uuid

import psutil

STAGE = "nightly_quick"
PHASES = ("metadata", "small")
MAX_CHUNKS = 5
MIN_AVAILABLE_MIB = 4096
START_WINDOW_SECONDS = 600
SOURCE_UNAVAILABLE = "Исходный каталог недоступен"
TAIL_FILES = 48
TAIL_BYTES = 32 * 1024 * 1024
TAIL_FILE_BYTES = 8 * 1024 * 1024
TAIL_PER_FILE = 64
# Budget a full slice for each selected file. Memory, CPU, time and byte limits still apply.
TAIL_POINTS = TAIL_FILES * TAIL_PER_FILE
TAIL_SECONDS = 20 * 60
TAIL_CPU_PERCENT = 80
TAIL_EXTENSIONS = {".doc", ".docx", ".xls", ".xlsx", ".xlsm", ".pptx", ".rtf", ".pdf", ".txt", ".csv"}


def start_window_seconds(hour: int, minute: int) -> int:
    # Allow a blocked overnight job to wait for headroom, never catch up in office hours.
    if 0 <= hour < 6:
        return min(3 * 3600, (6 * 60 - hour * 60 - minute) * 60)
    return START_WINDOW_SECONDS


def check_resources(catalog: str | Path) -> int:
    """Validate the source and return available MiB for this stage."""
    try:
        available = psutil.virtual_memory().available // (1024 * 1024)
        accessible = bool(catalog) and Path(catalog).is_dir()
    except (OSError, psutil.Error) as exc:
        raise RuntimeError("Не удалось проверить ресурсы для ночной индексации") from exc
    if available < MIN_AVAILABLE_MIB:
        raise RuntimeError(f"Недостаточно RAM: доступно {available} МиБ, требуется {MIN_AVAILABLE_MIB} МиБ")
    if not accessible:
        raise RuntimeError(SOURCE_UNAVAILABLE)
    return available


def read_workers(requested: int, available_mib: int) -> int:
    # Auto stays conservative overnight; never use the daytime CPU-based default.
    return 2 if requested >= 2 and available_mib >= 2 * MIN_AVAILABLE_MIB else 1


def is_nightly_run(row: dict) -> bool:
    return str(row.get("note") or "").split(" | ", 1)[0] == f"stage={STAGE}"


def tail_eligible(task: dict, row: dict | None) -> bool:
    """Only add to a known, unchanged generation. Never reconcile missing paths here."""
    return bool(
        row and row.get("status") == "ok" and not row.get("cloud_file_id")
        and row.get("fingerprint") == task["fingerprint"]
        and 0 < task["size_bytes"] <= TAIL_FILE_BYTES
        and str(row.get("extension") or "").lower() in TAIL_EXTENSIONS
        and (
            (row["stage"] == "partial" and int(row.get("indexed_chunks") or 0) > 0)
            or (row["stage"] == "metadata" and not row.get("indexed_chunks"))
        )
    )


def select_tail(tasks, snapshot: dict) -> list[dict]:
    # Rotate even if a file repeatedly fails prefix validation. Reuse the inventory
    # from the quick pass, including archive members, without a third tree walk.
    pool = [task for task in tasks if tail_eligible(task, snapshot.get(task["state_key"]))]
    if not pool:
        return []
    pool.sort(key=lambda t: t["state_key"])
    start = datetime.now().toordinal() * TAIL_FILES % len(pool)
    remaining = TAIL_BYTES
    selected = []
    for task in pool[start:] + pool[:start]:
        if task["size_bytes"] <= remaining:
            selected.append(task)
            remaining -= task["size_bytes"]
            if len(selected) == TAIL_FILES:
                break
    return selected


def tail_stop_reason(catalog: Path, deadline: float) -> str:
    if datetime.now().hour >= 6 or time.monotonic() >= deadline:
        return "окончание ночного окна или лимит времени"
    try:
        check_resources(catalog)
        if psutil.cpu_percent(interval=0.2) >= TAIL_CPU_PERCENT:
            return "высокая загрузка процессора"
    except (RuntimeError, psutil.Error, OSError) as exc:
        return str(exc) or "нет данных о ресурсах"
    return ""


def prefix_matches(indexer, file_key: str, relative_path: Path, chunks: list[str], offset: int) -> bool:
    """Check the quick prefix and the continuation boundary before appending."""
    if offset > len(chunks):
        return False
    doc_id = indexer._doc_id(file_key, relative_path)
    sample = set(range(min(offset, MAX_CHUNKS))) | {offset - 1}
    expected = {
        str(uuid.uuid5(uuid.NAMESPACE_URL, f"{doc_id}:chunk:{i}")):
        indexer._strip_provenance_markers(chunks[i]) or chunks[i]
        for i in sample
    }
    points = indexer.qdrant.retrieve(
        collection_name=indexer.collection_name, ids=list(expected),
        with_payload=["text", "full_path"], with_vectors=False, timeout=10,
    )
    return len(points) == len(expected) and all(
        (point.payload or {}).get("full_path") == file_key
        and expected.get(str(point.id)) == point.payload.get("text")
        for point in points
    )
