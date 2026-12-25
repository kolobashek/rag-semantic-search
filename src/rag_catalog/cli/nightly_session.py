"""Retry a due nightly index from the Windows session owning the source drive."""
from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe", action="store_true", help="Check source and RAM without starting a job")
    args = parser.parse_args(argv)
    if not args.probe and datetime.now().hour >= 6:
        return 0
    from rag_catalog.core.rag_core import load_config
    cfg = load_config()
    if args.probe:
        import psutil

        from rag_catalog.core import nightly_index
        source = cfg.get("catalog_path")
        accessible = bool(source) and Path(source).is_dir()
        print(f"source_accessible={accessible} available_mib={psutil.virtual_memory().available >> 20} "
              f"required_mib={nightly_index.MIN_AVAILABLE_MIB}")
        return 0 if accessible else 1
    from rag_catalog.ui.system import _run_scheduler_tick
    _run_scheduler_tick(cfg, interactive_fallback=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
