"""Read the private MAX / Telegram feedback inbox from a local Codex session."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime

from rag_catalog.integrations import feedback_inbox as inbox


def read(cfg: dict, number: int | None = None, limit: int = 20) -> list[dict]:
    if not (inbox.directory(cfg) / "feedback.sqlite3").is_file():
        return []
    with inbox.connect(cfg) as db:
        rows = db.execute("""SELECT id,provider,sent,received,kind,forwarded,author,caption,
                                    state,attempts,error,recognized,result FROM feedback
                             WHERE (? IS NULL OR id=?) ORDER BY id DESC LIMIT ?""",
                          (number, number, limit)).fetchall()
    result = []
    for row in rows:
        data = dict(row)
        for field in ("sent", "received"):
            data[field] = datetime.fromtimestamp(data[field]).astimezone().isoformat()
        data["forwarded"] = bool(data["forwarded"])
        analysis = json.loads(data.pop("result") or "{}")
        if number is None:
            data["summary"] = analysis.get("summary") or (data["recognized"] or "")[:220]
            del data["recognized"], data["caption"]
        else:
            data["codex"] = analysis
        result.append(data)
    return result


def main(argv=None) -> int:
    from rag_catalog.core.rag_core import load_config

    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("list").add_argument("--limit", type=int, default=20)
    for command in ("show", "retry"):
        commands.add_parser(command).add_argument("id", type=int)
    args = parser.parse_args(argv)
    cfg = load_config()
    if not cfg.get("feedback_state_dir"):
        parser.error("Приём для Codex не настроен")
    if args.action == "retry":
        with inbox.connect(cfg) as db:
            updated = db.execute("""UPDATE feedback SET state='queued', available=0, attempts=0, error=NULL
                                    WHERE id=? AND state='failed' AND media IS NOT NULL""", (args.id,))
            if not updated.rowcount:
                parser.error("Повтор доступен только для записей со статусом failed")
    rows = read(cfg, getattr(args, "id", None), min(200, max(1, getattr(args, "limit", 1))))
    if not rows and args.action != "list":
        parser.error("Такой записи нет")
    if not sys.stdout.isatty() and hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    print(json.dumps(rows, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
