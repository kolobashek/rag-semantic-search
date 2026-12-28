import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from rag_catalog.core import shift_trash
from rag_catalog.core.shift_attachments import ShiftAttachments
from rag_catalog.core.shift_trash import ShiftTrash
from rag_catalog.core.waybill_documents import WaybillDocuments
from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture
def journal(tmp_path):
    orgs = {"north": "Север", "south": "Юг"}
    users = {}
    for login, name, role, org in (
        ("dispatcher", "Дарья Соколова", "dispatcher", "north"),
        ("admin", "Иван Орлов", "admin", "north"),
        ("driver", "Анна Белова", "driver", "north"),
        ("other", "Олег Смирнов", "dispatcher", "south"),
    ):
        users[login] = dict(username=login, display_name=name, role=role,
                            organization_roles={org: [role]}, status="active")
    users["dispatcher"]["organization_roles"]["south"] = ["driver"]
    users["admin"]["organization_roles"]["south"] = ["admin"]
    auth = SimpleNamespace(get_user_by_session=users.get, get_user=lambda username: users.get(username),
                           list_employee_organizations=lambda: [dict(id=k, name=v) for k, v in orgs.items()])
    return WorkShiftJournal(tmp_path / "shifts.db", auth)


def create(journal, number="001", **changes):
    data = dict(work_date="2026-11-05", employee="driver", organization="Север", equipment="Машина " + number,
                workplace="Карьер", partner="Заказчик", waybill_number=number, hours=8, shift_number=1)
    return journal.save("admin", {**data, **changes})


def delete(journal, row, token="dispatcher"):
    journal.delete(token, row["id"], row["revision"])
    return row["id"], row["revision"] + 1


def test_complete_trash_and_history_indexes_hide_other_scopes_and_snapshots(journal):
    trash = ShiftTrash(journal)
    versions = [delete(journal, create(journal, str(i))) for i in range(51)]
    south = delete(journal, create(journal, "south", organization="Юг", employee="other"), "other")
    rows = trash.summary("dispatcher", organization_id="north")
    assert [(r["id"], r["revision"]) for r in rows] == versions[::-1]
    assert all("cargo_lines" not in r and "comment" not in r for r in rows)
    assert trash.summary("dispatcher", organization_id="north", query="машина 0") == [rows[-1]]
    with pytest.raises(PermissionError):
        trash.summary("dispatcher", organization_id="south")
    events = journal.audit_index("dispatcher")
    assert len(events) == 102
    assert {e["shift_id"] for e in events} == {v[0] for v in versions}
    assert all("snapshot" not in e and "changes" not in e for e in events)
    expected = journal.audit("dispatcher", offset=100)["rows"][0]
    assert expected["id"] == events[100]["id"]
    assert journal.audit_event("dispatcher", expected["id"]) == expected
    other = next(r for r in journal.audit_index("admin") if r["shift_id"] == south[0])
    with pytest.raises(PermissionError):
        journal.audit_event("dispatcher", other["id"])
    with pytest.raises(PermissionError):
        journal.audit_index("driver")
    with pytest.raises(PermissionError):
        journal.audit_event("driver", expected["id"])


def test_listing_scope_filters_pagination_and_last_deleter(journal):
    trash = ShiftTrash(journal)
    a, b = [create(journal, number) for number in ("17", "18")]
    journal.batch_delete("dispatcher", [(a["id"], 1), (b["id"], 1)])
    delete(journal, create(journal, "19", organization="Юг", employee="other"), "other")
    create(journal, "20")
    first, second = [trash.list("dispatcher", organization_id="north", limit=1, offset=i) for i in (0, 1)]
    assert first["count"] == second["count"] == 2
    assert [p["rows"][0]["id"] for p in (first, second)] == [b["id"], a["id"]]
    for text in ("сОКОЛОВА", "БЕЛОВА", "карьер", "север", "машина"):
        assert trash.list("dispatcher", organization_id="north", query=text)["count"] == 2
    assert trash.list("admin", organization_id="north", query="17")["count"] == 1
    assert trash.list("admin", organization_id="north", query="%")["count"] == 0
    row, = trash.restore("admin", [(a["id"], 2)])
    delete(journal, row, "admin")
    journal.auth.get_user("admin")["display_name"] = "Другое имя"
    latest, = trash.list("admin", organization_id="north", query="17")["rows"]
    assert (latest["deleted_by"], latest["deleted_by_name"], latest["revision"]) == ("admin", "Иван Орлов", 4)
    assert latest["deleted_at"] == journal.history("admin", a["id"])[-1]["created_at"]
    assert datetime.fromisoformat(latest["expires_at"]) - datetime.fromisoformat(latest["deleted_at"]) == timedelta(days=30)


def test_restore_preserves_approved_shift_original_forms_and_private_pricing(journal):
    trash = ShiftTrash(journal)
    sid = create(journal)["id"]
    files = ShiftAttachments(journal)
    file_id = files.add("driver", sid, "event-1", "scan.pdf", b"proof")
    forms = WaybillDocuments(journal)
    forms.save("dispatcher", sid, "bulldozer", {}, 0, 1)
    with journal._connection() as conn:
        work = [dict(rate_id=7, work="Погрузка", unit="hour", quantity=8, kopecks=234567)]
        conn.execute("UPDATE shifts SET work_lines=? WHERE id=?", (json.dumps(work), sid))
    approved = journal.transition("admin", sid, 1, "approved")
    pair = delete(journal, approved)
    with pytest.raises(PermissionError):
        files.read("driver", sid, file_id)
    listing = trash.list("dispatcher", organization_id="north")
    restored, = trash.restore("admin", [pair])
    assert "234567" not in str([listing, restored])
    assert (restored["id"], restored["revision"], restored["status"], restored["deleted"]) == (sid, 4, "approved", 0)
    assert journal.get("driver", sid)["waybill_number"] == "001"
    assert files.read("driver", sid, file_id)["content"] == b"proof"
    assert forms.draft("driver", sid, "bulldozer")["revision"] == 1
    with journal._connection() as conn:
        assert json.loads(conn.execute("SELECT work_lines FROM shifts WHERE id=?", (sid,)).fetchone()[0]) == work
    event = journal.history("admin", sid)[-1]
    assert (event["action"], event["actor"], event["actor_name"]) == ("restore", "admin", "Иван Орлов")
    assert event["changes"]["deleted"] == [1, 0]
    assert trash.list("admin", organization_id="north") == {"rows": [], "count": 0}


def test_thirty_day_cutoff_is_enforced_even_without_opening_trash(journal, monkeypatch):
    sid = create(journal)["id"]
    with journal._connection() as conn:
        conn.execute("INSERT INTO shift_hour_prices(shift_id,component,kopecks,actor) VALUES(?,?,?,?)",
                     (sid, "work", 123456, "admin"))
    pair = delete(journal, journal.get("admin", sid))
    history = journal.history("admin", sid)
    deadline = datetime.fromisoformat(history[-1]["created_at"]) + timedelta(days=30)
    trash = ShiftTrash(journal)
    monkeypatch.setattr(shift_trash, "_now", lambda: (deadline - timedelta(microseconds=1)).isoformat())
    assert trash.list("admin", organization_id="north")["count"] == 1
    monkeypatch.setattr(shift_trash, "_now", deadline.isoformat)
    with pytest.raises(ValueError, match="истёк"):
        trash.restore("admin", [pair])
    assert trash.list("admin", organization_id="north")["count"] == 0
    assert journal.history("admin", sid) == history
    with journal._connection() as conn:
        assert conn.execute("SELECT kopecks FROM shift_hour_prices WHERE shift_id=?", (sid,)).fetchone()[0] == 123456
        assert conn.execute("SELECT deleted FROM shifts WHERE id=?", (sid,)).fetchone()[0] == 1


def test_restore_authorization_revision_and_atomic_rollback(journal):
    trash = ShiftTrash(journal)
    first, second = [delete(journal, create(journal, number)) for number in ("A", "B")]
    south = delete(journal, create(journal, "C", organization="Юг", employee="other"), "other")
    for token, org in (("driver", "north"), ("dispatcher", "south"), ("other", "north"), ("invalid", "north")):
        with pytest.raises(PermissionError):
            trash.list(token, organization_id=org)
    with pytest.raises(PermissionError):
        trash.restore("driver", [first])
    with pytest.raises(PermissionError):
        trash.restore("dispatcher", [first, south])
    with pytest.raises(ValueError, match="одной организации"):
        trash.restore("admin", [first, south])
    for selection in ([], [first, first], [first, (second[0], 1)], [(True, 2)], [(1, True)], [(1,)],
                      [(n, 2) for n in range(1, 202)]):
        with pytest.raises(ValueError):
            trash.restore("admin", selection)
    assert journal.history("admin", first[0])[-1]["action"] == "delete"
    assert [r["id"] for r in trash.restore("dispatcher", [first, second])] == [first[0], second[0]]


def test_duplicates_across_active_and_deleted_rows_never_partially_restore(journal):
    trash = ShiftTrash(journal)
    independent = delete(journal, create(journal, "A"))
    old = delete(journal, create(journal, "B"))
    replacement = create(journal, "B")
    with pytest.raises(ValueError, match="дублирует"):
        trash.restore("admin", [independent, old])
    assert journal.get("admin", replacement["id"])["revision"] == 1
    new = delete(journal, replacement)
    with pytest.raises(ValueError, match="дублирует"):
        trash.restore("admin", [old, new])
    assert trash.list("dispatcher", organization_id="north")["count"] == 3
    assert all(e["action"] != "restore" for e in journal.audit("admin")["rows"])


@pytest.mark.parametrize("move", [False, True])
def test_resource_overlap_is_only_replaced_by_explicit_approval(journal, move):
    trash = ShiftTrash(journal)
    original = delete(journal, create(journal, "A"))
    other = create(journal, "B")
    pair, = trash.compare("admin", [original], include_overlaps=True)
    assert pair["overlap"] == "сотрудник"
    assert pair["active"]["id"] == other["id"]
    with pytest.raises(ValueError, match="Повторите сравнение"):
        trash.restore("admin", [original], replace=[], overlap_choices=[(other["id"], 2, True)])
    saved, = trash.restore("admin", [original], replace=[], overlap_choices=[(other["id"], 1, move)])
    assert saved["id"] == original[0]
    assert bool(saved["conflict"]) != move
    assert trash.list("dispatcher", organization_id="north")["count"] == int(move)
    assert journal.history("admin", other["id"])[-1]["action"] == ("delete" if move else "create")


def test_two_dispatchers_can_restore_only_once(journal):
    trash = ShiftTrash(journal)
    pair = delete(journal, create(journal))

    def restore(token):
        try:
            return trash.restore(token, [pair])[0]["revision"]
        except ValueError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(restore, ["admin", "dispatcher"]))
    assert results.count(3) == results.count(None) == 1
    assert [e["action"] for e in journal.history("admin", pair[0])] == ["create", "delete", "restore"]


def test_compare_and_replace_exact_conflicts_preserve_both_documents(journal):
    trash = ShiftTrash(journal)
    original = create(journal, "01", comment="До сверки", repair_hours=1)
    files = ShiftAttachments(journal)
    files.add("admin", original["id"], "doc-1", "first.pdf", b"first")
    old = delete(journal, original)
    independent = delete(journal, create(journal, "02"))
    assert trash.compare("dispatcher", [old, independent]) == []
    current = create(journal, "03", equipment="МАШИНА 01", comment="После сверки", hours=5)
    current_id = current["id"]
    files.add("driver", current_id, "doc-2", "second.pdf", b"second")
    journal.transition("admin", current_id, 1, "approved")
    with journal._connection() as conn:
        work = [dict(rate_id=7, work="Перевозка", unit="hour", quantity=5, kopecks=123456)]
        conn.execute("UPDATE shifts SET work_lines=? WHERE id IN (?,?)", (json.dumps(work), current_id, old[0]))
    pair, = trash.compare("dispatcher", [independent, old])
    assert "123456" not in str(pair)
    assert pair["removed"]["id"] == old[0] and pair["removed"]["repair_minutes"] == 60
    assert pair["active"]["status"] == "approved" and pair["active"]["work_minutes"] == 300
    assert [pair[k]["comment"] for k in ("removed", "active")] == ["До сверки", "После сверки"]
    assert journal.get("driver", current_id)["revision"] == 2  # comparison is read-only
    assert trash.list("dispatcher", organization_id="north")["count"] == 2
    restored = trash.restore("dispatcher", [independent, old], replace=[(current_id, 2)])
    assert [row["id"] for row in restored] == [independent[0], old[0]]
    assert files.list("driver", old[0])[0]["filename"] == "first.pdf"
    with pytest.raises(PermissionError):
        journal.get("driver", current_id)
    replaced, = trash.list("dispatcher", organization_id="north")["rows"]
    assert (replaced["id"], replaced["revision"], replaced["deleted_by"]) == (current_id, 3, "dispatcher")
    last = journal.history("admin", current_id)[-1]
    assert last["action"] == "delete" and f"№{old[0]}" in last["reason"]
    assert f"№{current_id}" in journal.history("admin", old[0])[-1]["reason"]
    trash.restore("admin", [(current_id, 3)], replace=[(old[0], 3)])
    assert files.list("driver", current_id)[0]["filename"] == "second.pdf"


def test_stale_partial_and_unrelated_replacements_are_rejected_atomically(journal):
    trash = ShiftTrash(journal)
    selected = [delete(journal, create(journal, number)) for number in ("1", "2")]
    first, second, unrelated = [create(journal, number) for number in ("1", "2", "3")]
    a, b = [row["id"] for row in (first, second)]
    pairs = trash.compare("admin", selected)
    reviewed = [(pair["active"]["id"], pair["active"]["revision"]) for pair in pairs]
    for invalid in [[], reviewed[:1], reviewed + [(unrelated["id"], 1)], [(a, 1), (a, 1)], [(a, 1), (b, True)]]:
        with pytest.raises(ValueError):
            trash.restore("admin", selected, replace=invalid)
    journal.transition("admin", b, 1, "approved")
    with pytest.raises(ValueError, match="Повторите сравнение"):
        trash.restore("admin", selected, replace=reviewed)
    journal.delete("admin", b, 2)
    with pytest.raises(ValueError, match="Повторите сравнение"):
        trash.restore("admin", selected, replace=[(a, 1), (b, 2)])
    assert journal.get("admin", a)["revision"] == journal.get("admin", unrelated["id"])["revision"] == 1
    assert trash.list("admin", organization_id="north")["count"] == 3
    assert all(e["action"] != "restore" for e in journal.audit("admin")["rows"])


def test_foreign_organization_conflicts_cannot_be_compared_or_replaced(journal):
    trash = ShiftTrash(journal)
    selected = delete(journal, create(journal, "01", employee="dispatcher"))
    current = create(journal, "01", organization="Юг", employee="dispatcher", comment="Не раскрывать")
    for token in ("dispatcher", "admin", "driver"):
        with pytest.raises(PermissionError):
            trash.compare(token, [selected])
        with pytest.raises(PermissionError):
            trash.restore(token, [selected], replace=[(current["id"], 1)])
    assert journal.get("admin", current["id"])["revision"] == 1
