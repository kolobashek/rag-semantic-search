"""Bounded profile for unattended catalogue updates."""
from pathlib import Path

import psutil

STAGE = "nightly_quick"
PHASES = ("metadata", "small")
MAX_CHUNKS = 5
MIN_AVAILABLE_MIB = 4096
START_WINDOW_SECONDS = 600
SOURCE_UNAVAILABLE = "Исходный каталог недоступен"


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
