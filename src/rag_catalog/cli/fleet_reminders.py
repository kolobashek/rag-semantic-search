"""Send private fleet deadline digests. Dry run unless explicitly scheduled with --send."""

import argparse
from contextlib import closing
from datetime import date, datetime
import json
from pathlib import Path
import sqlite3

from rag_catalog.core.employee_onboarding import normalize_sender_id, with_organizations
from rag_catalog.core.fleet import DEADLINES, KINDS, FleetRegister
from rag_catalog.integrations.employee_portal import dispatch_notice, employee_office_url


ROOT = Path(__file__).resolve().parents[3]
STAGES = (0, 1, 7, 30)


def _reader(path):
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("BEGIN")
    return closing(conn)


def _recipient(path, username):
    with _reader(path) as users:
        row = users.execute("""
            SELECT u.username,u.telegram_chat_id,u.telegram_linked_at,m.max_user_id
            FROM users u LEFT JOIN max_bindings m ON m.user_id=u.id
            WHERE u.username=? AND u.status='active' AND u.must_change_password=0
        """, (username,)).fetchone()
        if not row:
            return {}, {}
        roles = with_organizations(users, {"username": username})["organization_roles"]
        scopes = {org: ["fleet"] for org, group in roles.items() if "fleet" in group}
        contacts = {
            "telegram": normalize_sender_id(row["telegram_chat_id"]) if row["telegram_linked_at"] else "",
            "max": normalize_sender_id(row["max_user_id"]),
        }
        return scopes, {k: v for k, v in contacts.items() if v and scopes}


def _deadlines(path, scopes, today):
    if not scopes:
        return []
    with _reader(path) as db:
        machines = FleetRegister._machines_for(db, {"organization_roles": scopes})
    pending = []
    for machine in machines:
        if machine["archived"] or machine["registration"] == "Снята с учёта" or machine["sale_status"] == "Продана":
            continue
        for kind in DEADLINES:
            if not machine[kind]:
                continue
            due = date.fromisoformat(machine[kind])
            days = (due - today).days
            if days > STAGES[-1]:
                continue
            # A late run (or a new binding) sends only the closest reminder, not the backlog.
            stage = -1 if days < 0 else next(s for s in STAGES if days <= s)
            when = {-1: "срок прошёл", 0: "сегодня", 1: "завтра"}.get(stage, f"через {days} дн.")
            name = " ".join(machine["name"].split())
            line = f"{name}: {KINDS[kind]} до {due:%d.%m.%Y} ({when})"
            pending.append(((machine["id"], kind, due.isoformat(), stage), line))
    return sorted(pending, key=lambda item: (item[0][2], item[1]))


def _batch(items, office):
    header = "Техника: проверьте сроки по данным RAG\n"
    footer = f"\n\n{office.rstrip('/')}/fleet" if office else ""
    text, keys = header, []
    for key, line in items:
        if keys and len((text + line + footer).encode("utf-16-le")) > 6000:
            break
        keys.append(key)
        text += line + "\n"
    return keys, text.rstrip() + footer


def run(cfg, username, *, send=False, today=None):
    today = today or date.today()
    users = ROOT / (cfg.get("users_db_path") or "data/rag_users.db")
    journal = ROOT / (cfg.get("work_shifts_db_path") or "data/work_shifts.db")
    state = journal.with_name("fleet_reminders.db")
    scopes, contacts = _recipient(users, username)
    items = _deadlines(journal, scopes, today)
    result = dict(authorized=bool(scopes), channels=list(contacts), deadlines=len(items),
                  pending={}, delivered={}, failed=[])
    if not contacts or not items:
        return result

    # Only the small, separate receipt DB is locked during network I/O. A second
    # run must see the first run's receipts before it builds a new digest.
    if not send and not state.exists():
        result["pending"] = {channel: len(items) for channel in contacts}
        return result
    with closing(sqlite3.connect(state, timeout=10)) as db:
        if send:
            db.execute("""CREATE TABLE IF NOT EXISTS sent(
                username TEXT, channel TEXT, machine INTEGER, kind TEXT, due TEXT, stage INTEGER,
                sent_on TEXT, PRIMARY KEY(username,channel,machine,kind,due,stage))""")
        for channel, address in contacts.items():
            result["delivered"][channel] = 0
            while True:
                with db:
                    db.execute("BEGIN IMMEDIATE" if send else "BEGIN")
                    sent = set(db.execute("SELECT machine,kind,due,stage FROM sent WHERE username=? AND channel=?",
                                          (username, channel)))
                    waiting = [(key, line) for key, line in items if key not in sent]
                    result["pending"].setdefault(channel, len(waiting))
                    if not send or not waiting:
                        break
                    keys, text = _batch(waiting, employee_office_url(cfg))
                    current, links = _recipient(users, username)
                    if current != scopes or links.get(channel) != address:
                        break
                    notice = {"provider": channel, "sender_id": address, "text": text}
                    if not dispatch_notice(cfg, notice):
                        result["failed"].append(channel)
                        break
                    db.executemany("INSERT INTO sent VALUES (?,?,?,?,?,?,?)",
                                   [(username, channel, *key, today.isoformat()) for key in keys])
                    result["delivered"][channel] += len(keys)
                    if len(waiting) == len(keys):
                        break
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--username", required=True)
    parser.add_argument("--send", action="store_true")
    args = parser.parse_args()
    from rag_catalog.core.rag_core import load_config

    try:
        result = run(load_config(), args.username, send=args.send)
    except Exception as exc:
        # Never log bot URLs, tokens, chat IDs or the notification text.
        result = {"failed": [type(exc).__name__]}
    summary = json.dumps({"time": datetime.now().astimezone().isoformat(), **result})
    if args.send:
        logs = ROOT / "logs"
        logs.mkdir(exist_ok=True)
        with (logs / "fleet_reminders.log").open("a", encoding="utf-8") as log:
            log.write(summary + "\n")
    print(summary)
    return int(bool(result["failed"]))


if __name__ == "__main__":
    raise SystemExit(main())
