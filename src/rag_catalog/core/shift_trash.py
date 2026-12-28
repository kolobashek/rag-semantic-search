"""Time-limited recovery of deleted shifts, including their original waybills."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from . import shift_operations as ops
from .work_shifts import WorkShiftJournal, _journal_row, _manager, _scope_sql, _shift_versions

RETENTION_DAYS = 30


def _now():
    return datetime.now(timezone.utc).isoformat()


def _expires_at(deleted_at):
    # The journal stamps updated_at in UTC in the same transaction as deleted=1.
    # Legacy rows without a trustworthy timestamp must never be recoverable forever.
    try:
        stamp = datetime.fromisoformat(deleted_at)
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return (stamp.astimezone(timezone.utc) + timedelta(days=RETENTION_DAYS)).isoformat()
    except (ValueError, TypeError, OverflowError):
        return ""


class ShiftTrash:
    """Expiry removes the recovery option, leaving audit, pricing and document references intact."""

    def __init__(self, journal: WorkShiftJournal):
        self.journal = journal

    def list(self, token: str, *, organization_id: str, query: str = "", offset: int = 0, limit: int = 50) -> dict:
        return self._list(token, organization_id, query, offset, limit, summary=False)

    def summary(self, token: str, *, organization_id: str, query: str = "") -> list[dict]:
        """All recoverable keys and visible fields, without cargo or other shift details."""
        return self._list(token, organization_id, query, 0, 50, summary=True)["rows"]

    def _list(self, token, organization_id, query, offset, limit, *, summary):
        user = self.journal._user(token)
        if not _manager(user, organization_id):
            raise PermissionError("Корзина доступна диспетчеру организации")
        if type(offset) is not int or not 0 <= offset < 2**63 or type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Некорректная страница корзины")

        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            conn.create_function("trash_expiry", 1, _expires_at, deterministic=True)
            source = """FROM shifts s LEFT JOIN shift_events e ON e.id=(
                           SELECT id FROM shift_events WHERE shift_id=s.id AND action='delete'
                           ORDER BY id DESC LIMIT 1)
                        WHERE s.deleted=1 AND s.organization_id=? AND trash_expiry(s.updated_at)>?"""
            params = [organization_id, _now()]
            if query.strip():
                conn.create_function("fold", 1, str.casefold, deterministic=True)
                source += """ AND instr(fold(s.employee_name || ' ' || s.employee || ' ' || s.waybill_number
                              || ' ' || s.equipment || ' ' || s.registration_number || ' ' || s.workplace
                              || ' ' || s.organization || ' ' || coalesce(e.actor,'')
                              || ' ' || coalesce(e.actor_name,'')), ?) > 0"""
                params.append(query.strip().casefold())
            fields = ("s.id,s.revision,s.work_date,s.shift_number,s.employee_name,s.waybill_number,s.equipment,s.workplace"
                      if summary else "s.*")
            sql = (f"SELECT {fields}, coalesce(e.actor,'') AS actor, coalesce(e.actor_name,'') AS actor_name, "
                   "s.updated_at AS deleted_at, trash_expiry(s.updated_at) AS expires_at "
                   + source + " ORDER BY s.updated_at DESC, s.id DESC")
            if summary:
                rows = [dict(row) for row in conn.execute(sql, params)]
                count = len(rows)
            else:
                count = conn.execute("SELECT count(*) " + source, params).fetchone()[0]
                rows = [_journal_row(row) for row in conn.execute(sql + " LIMIT ? OFFSET ?", (*params, limit, offset))]
        self.journal._resolve_legacy_authors(row for row in rows if row["actor"])
        for row in rows:
            row["deleted_by"] = row.pop("actor")
            row["deleted_by_name"] = row.pop("actor_name")
        return {"rows": rows, "count": count}

    def _check(self, conn, user, selections, now):
        """Check the same snapshot used for comparison or for the whole restore transaction."""
        selected, conflicts = [], {}
        keys = set()
        for shift_id, revision in _shift_versions(selections).items():
            row = conn.execute("SELECT * FROM shifts WHERE id=?", (shift_id,)).fetchone()
            if not row or not _manager(user, row["organization_id"]):
                raise PermissionError("Смена недоступна для восстановления")
            if selected and row["organization_id"] != selected[0]["organization_id"]:
                raise ValueError("Выберите смены одной организации журнала")
            if row["deleted"] != 1 or row["revision"] != revision:
                raise ValueError(f"Смена №{shift_id} уже изменена. Обновите корзину.")
            if _expires_at(row["updated_at"]) <= now:
                raise ValueError(f"Срок восстановления смены №{shift_id} истёк")
            # Match shifts_unique_active exactly. Other overlaps remain advisory in the journal.
            key = row["employee"], row["work_date"], row["shift_number"], row["equipment_key"]
            if key in keys:
                raise ValueError(f"Смена №{shift_id} дублирует выбранную смену. Выберите одну из удалённых версий.")
            keys.add(key)
            selected.append(row)
            active = conn.execute("""SELECT * FROM shifts WHERE deleted=0 AND employee=?
                                     AND work_date=? AND shift_number=? AND equipment_key=?""", key).fetchone()
            if active:
                if active["organization_id"] != row["organization_id"]:
                    raise PermissionError("Конфликтующую смену нельзя заменить в этой организации")
                conflicts[shift_id] = active
        return selected, conflicts

    @staticmethod
    def _overlaps(conn, selected, conflicts):
        """Resource warnings may be legitimate. Never treat them as mandatory replacements."""
        matches = {}
        org = selected[0]["organization_id"]
        ops.conflicts(conn, [dict(row) for row in selected], "organization_id=?", [org], matches=matches)
        for active in conflicts.values():
            matches.pop(active["id"], None)
        if not matches:
            return []
        rows = conn.execute("SELECT * FROM shifts WHERE id IN (SELECT value FROM json_each(?)) ORDER BY id",
                            (json.dumps(list(matches)),))
        return [(row, matches[row["id"]]) for row in rows]

    def compare(self, token: str, selections: list[tuple[int, int]], *, include_overlaps=False) -> list[dict]:
        user = self.journal._user(token)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            selected, conflicts = self._check(conn, user, selections, _now())
            pairs = [{"removed": _journal_row(row), "active": _journal_row(conflicts[row["id"]])}
                     for row in selected if row["id"] in conflicts]
            if include_overlaps:
                for active, matching in self._overlaps(conn, selected, conflicts):
                    for row in selected:
                        if row["id"] in matching:
                            pairs.append({"removed": _journal_row(row), "active": _journal_row(active),
                                          "overlap": ", ".join(sorted(matching[row["id"]]))})
            return pairs

    def restore(self, token: str, selections: list[tuple[int, int]], *,
                replace: list[tuple[int, int]] | None = None, overlap_choices=None) -> list[dict]:
        user = self.journal._user(token)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            now = _now()
            selected, conflicts = self._check(conn, user, selections, now)
            if replace is None and conflicts:
                raise ValueError(f"Смена №{next(iter(conflicts))} дублирует действующую смену. Сравните записи.")
            if replace is not None:
                actual = {active["id"]: active["revision"] for active in conflicts.values()}
                if _shift_versions(replace, allow_empty=True) != actual:
                    raise ValueError("Список конфликтующих смен изменился. Повторите сравнение.")
            if overlap_choices is not None:
                overlaps = self._overlaps(conn, selected, conflicts)
                if (not isinstance(overlap_choices, list) or len(overlap_choices) != len(overlaps)
                        or any(not isinstance(item, tuple) or len(item) != 3 or type(item[2]) is not bool
                               or type(item[0]) is not int or type(item[1]) is not int
                               or item[:2] != (active["id"], active["revision"])
                               for item, (active, _) in zip(overlap_choices, overlaps))):
                    raise ValueError("Пересечения изменились. Повторите сравнение.")
                for (_, _, move), (active, matching) in zip(overlap_choices, overlaps):
                    if move:
                        conn.execute("UPDATE shifts SET deleted=1, revision=revision+1, updated_at=? WHERE id=?",
                                     (now, active["id"]))
                        self.journal._event(conn, active["id"], user, "delete",
                                            "Замена при восстановлении смен №" + ", ".join(map(str, matching)))
            results = []
            for row in selected:
                shift_id = row["id"]
                active = conflicts.get(shift_id)
                reason = ""
                if active:
                    conn.execute("UPDATE shifts SET deleted=1, revision=revision+1, updated_at=? WHERE id=?",
                                 (now, active["id"]))
                    self.journal._event(conn, active["id"], user, "delete",
                                        f"Замена при восстановлении смены №{shift_id}")
                    reason = f"Вместо смены №{active['id']}"
                conn.execute("UPDATE shifts SET deleted=0, revision=revision+1, updated_at=? WHERE id=?",
                             (now, shift_id))
                results.append(self.journal._event(conn, shift_id, user, "restore", reason))
            ops.conflicts(conn, results, *_scope_sql(user, management=True))
            return results
