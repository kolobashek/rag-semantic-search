from datetime import datetime
from io import BytesIO
from types import SimpleNamespace
from zipfile import ZipFile

import pytest

from rag_catalog.core.shift_operations import printable_shift
from rag_catalog.core.waybill_documents import WaybillDocuments
from rag_catalog.core.waybill_registers import WaybillRegisters
from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture
def cards(tmp_path):
    people = {}
    for username, org, role in (("dispatcher", "north", "dispatcher"), ("admin", "north", "admin"),
                                ("driver", "north", "driver"), ("other", "south", "dispatcher")):
        people[username] = dict(username=username, display_name=username.title(), role=role, status="active",
                                organization_roles={org: [role]})
    people["other"]["organization_roles"]["north"] = ["driver"]
    auth = SimpleNamespace(get_user_by_session=people.get, get_user=lambda username: people.get(username),
                           list_employee_organizations=lambda: [dict(id="north", name="North"), dict(id="south", name="South")])
    journal = WorkShiftJournal(tmp_path / "shifts.db", auth)
    journal.save_reference("dispatcher", "equipment", "Truck", organization_id="north",
                           equipment_category="truck", licence_kind="road", licence_mark="C")
    journal.set_categories("dispatcher", "north", "driver", ["truck"], licences={
        "road": dict(marks=["C"], since="2026-01-01", until="2030-01-01")})
    row = journal.save("dispatcher", dict(organization="North", organization_id="north", work_date="2026-11-14",
                                          employee="driver", equipment="Truck", workplace="Site", partner="Partner",
                                          waybill_number="001", hours=8.5, shift_number=2, comment="Public"))
    journal.save_reference("admin", "organization", "North", organization_id="north")
    employer = next(r for r in journal.references("dispatcher") if r["kind"] == "organization")
    journal.save_employment("dispatcher", employee="driver", organization_id="north",
                            employer_id=employer["id"], hired_on="2026-11-01")
    staff = journal.save_employee("dispatcher", offline=True, create=True, display_name="Offline", organization_id="north")
    targets = [(r["kind"], r["id"]) for r in journal.references("dispatcher")]
    targets.extend([("employee", "driver"), ("employee", staff), ("shift", row["id"]),
                    ("register", ("2026-11", "Partner"))])
    templates = list(WaybillDocuments(journal).templates("admin", "north", row["id"]))
    targets.extend(("waybill", (row["id"], template)) for template in templates[:2])
    return journal, row, targets


def test_private_cards_scoped_and_persistent(cards):
    journal, row, targets = cards
    for i, (kind, key) in enumerate(targets):
        journal.add_comment("dispatcher", "north", kind, key, f"  Text {i}  ")
        for user, scope in [("driver", "north"), ("other", "north"), ("other", "south"), ("admin", "south")]:
            with pytest.raises(PermissionError):
                journal.comments(user, scope, kind, key)
            with pytest.raises(PermissionError):
                journal.add_comment(user, scope, kind, key, "Denied")
    journal = WorkShiftJournal(journal.path, journal.auth)
    for i, (kind, key) in enumerate(targets):
        item, = journal.comments("admin", "north", kind, key)["items"]
        assert item["body"] == f"Text {i}"
        assert (item["author"], item["author_name"]) == ("dispatcher", "Dispatcher")
        assert datetime.fromisoformat(item["created_at"]).tzinfo
    journal.auth.get_user_by_session("dispatcher")["organization_roles"]["north"] = ["driver"]
    with pytest.raises(PermissionError):
        journal.comments("dispatcher", "north", "shift", row["id"])


def test_card_comment_validation_and_cursor(cards):
    journal, row, _ = cards
    addr = ("admin", "north", "shift", row["id"])
    for value in ("  ", None, "t" * 4001, "bad\x00"):
        with pytest.raises(ValueError):
            journal.add_comment(*addr, value)
    for kind, key in [("shift", 999), ("other", 1), ("employee", "staff:invalid"), ("register", ("2026-12", "Partner"))]:
        with pytest.raises(PermissionError):
            journal.add_comment("dispatcher", "north", kind, key, "bad")
    for n in range(51):
        journal.add_comment(*addr, str(n))
    page = journal.comments(*addr)
    assert page["more"] and len(page["items"]) == 50 and page["items"][0]["body"] == "50"
    journal.add_comment(*addr, "New")
    tail = journal.comments(*addr, before=page["items"][-1]["id"])
    assert not tail["more"] and [t["body"] for t in tail["items"]] == ["0"]


def test_private_text_not_in_snapshots_print_or_exports(cards):
    journal, row, targets = cards
    marker = "INTERNAL_X51"
    for kind, key in targets:
        journal.add_comment("admin", "north", kind, key, marker)
    assert journal.get("driver", row["id"]) == row
    assert marker not in str(journal.history("driver", row["id"]))
    assert marker not in str(journal.audit("dispatcher"))
    for data in [journal.export_csv("admin", date_from="2026-11-01", date_to="2026-11-30"),
                 printable_shift(journal.get("admin", row["id"]), "draft")]:
        assert b"Public" in data and marker.encode() not in data
    store = WaybillDocuments(journal)
    sid, template = targets[-1][1]
    draft = store.draft("driver", sid, template)
    assert marker not in str(draft)
    form = store.preview("admin", sid, template, {}, 0, row["revision"])
    journal.transition("admin", sid, row["revision"], "approved")
    register = WaybillRegisters(journal).xlsx("admin", "north", "2026-11", "Partner")
    for output in (form, register):
        with ZipFile(BytesIO(output)) as book:
            assert all(marker.encode() not in book.read(f) for f in book.namelist())
