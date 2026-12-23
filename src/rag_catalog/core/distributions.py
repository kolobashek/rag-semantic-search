"""The top-level software library is searchable through Cloud Drive metadata only."""

from pathlib import Path, PureWindowsPath

DISTRIBUTIONS_ROOT = "Дистрибутивы"
DISTRIBUTION_UPLOAD_BYTES = 10 * 1024**3
_ROOT_KEY = DISTRIBUTIONS_ROOT.casefold()


def is_distribution_path(path: str) -> bool:
    """Match the virtual root and its descendants, including Windows separators."""
    clean = str(path or "").strip().replace("\\", "/").lstrip("/")
    while clean.startswith("./"):
        clean = clean[2:].lstrip("/")
    return clean.partition("/")[0].casefold() == _ROOT_KEY


def is_distribution_source(path: str | Path, catalog_root: str | Path) -> bool:
    """Check a physical catalog path lexically, without touching a network drive."""
    if not path or not catalog_root or _ROOT_KEY not in str(path).casefold():
        return False
    source = PureWindowsPath(str(path).split("::", 1)[0])
    try:
        relative = source.relative_to(PureWindowsPath(catalog_root))
    except ValueError:
        return False
    return is_distribution_path(relative.as_posix())
