"""Batch operations must keep every selection, price and event in one transaction."""

from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture
def desk(tmp_path):
    users = {
        key: dict(username=key, display_name=key.title(), role=role, status="active",
                  organization_roles={"default": [role]}, is_payroll_owner=key == "admin")
        for key, role in (("dispatcher", "dispatcher"), ("admin", "admin"), ("ivan", "driver"), ("vera", "driver"))
    }
    users["admin"]["organization_roles"]["south"] = ["admin"]
    auth = SimpleNamespace(get_user_by_session=users.get, get_user=lambda username: users.get(username),
                           list_users=lambda: list(users.values()),
                           list_employee_organizations=lambda: [dict(id="default", name="North"), dict(id="south", name="South")])
    journal = WorkShiftJournal(tmp_path / "shifts.db", auth)
    for key in ("ivan", "vera"):
        journal.set_categories("admin", "default", key, ["truck"], licences={
            "road": dict(marks=["C"], since="2026-01-01", until="2026-12-31")})
    truck, spare = [journal.save_reference("admin", "equipment", "Truck", registration_number=plate,
                                          equipment_category="truck", licence_kind="road", licence_mark="C")
                    for plate in ("A1", "B2")]
    data = dict(work_date="2026-10-12", employee="ivan", shift_number=1, organization="North",
                equipment=truck, workplace="Pit", partner="Client", waybill_number="014", comment="Note",
                hours=491 / 60, extra_minutes={"duty": 43}, repair_hours=1, breaks=0.5,
                time_from="09:00", time_to="19:00")
    return journal, data, spare


def _two(journal, data):
    return [(journal.save("dispatcher", dict(data, work_date=day))["id"], 1)
            for day in ("2026-10-12", "2026-10-13")]


def test_batch_preserves_per_shift_details_and_signatures(desk):
    journal, data, spare = desk
    data.update(assigned_employee="ivan", assigned_equipment=data["equipment"], trip_count=1,
                cargo=[dict(number="TN", kg=41000, unloaded_kg=41010)])
    first, second = _two(journal, data)
    journal.transition("dispatcher", *second, "approved")
    comment = journal.add_comment("admin", "default", "shift", first[0], "Private note")
    selections = [first, (second[0], 2)]
    before = [journal.get("dispatcher", sid) for sid, _ in selections]
    patch = dict(partner="New client", workplace="Site", employee="vera", equipment=spare)
    after = journal.batch_edit("dispatcher", selections, patch)
    assert [row["status"] for row in after] == ["draft", "submitted"]
    for old, row in zip(before, after, strict=True):
        assert row["revision"] == old["revision"] + 1
        assert row["employee_name"] == "Vera"
        assert row["equipment_key"] == spare.casefold() and row["registration_number"] == "B2"
        assert all(row[field] == value for field, value in patch.items())
        assert {k for k in old if row[k] != old[k]} <= patch.keys() | {
            "revision", "status", "updated_at", "registration_number", "equipment_key", "employee_name"}
        history = journal.history("admin", row["id"])
        assert history[-1]["action"] == "edit" and history[-1]["actor_name"] == "Dispatcher"
        assert history[-1]["changes"]["employee"] == ["ivan", "vera"]
        assert "Private note" not in str(history)
    assert journal.comments("dispatcher", "default", "shift", first[0])["items"][0]["id"] == comment
    assert journal.batch_edit("admin", [(r["id"], r["revision"]) for r in after], patch) == []
    assert [journal.get("admin", row["id"]) for row in after] == after


def test_batch_conflict_rolls_back_references_events_and_pay_overrides(desk):
    journal, data, _ = desk
    first, second = _two(journal, data)
    journal.save("dispatcher", dict(data, work_date="2026-10-13", employee="vera"))
    with journal._connection() as conn:
        conn.execute("INSERT INTO shift_hour_prices(shift_id,component,kopecks,actor) VALUES(?,'work',12345,'admin')",
                     (first[0],))
    with pytest.raises(ValueError, match=f"№{second[0]}"):
        journal.batch_edit("dispatcher", [first, second], {"employee": "vera", "partner": "New"})
    assert len(journal.history("admin", first[0])) == 1
    assert journal.get("admin", first[0])["employee"] == "ivan"
    assert not any(row["name"] == "New" for row in journal.references("admin"))
    with journal._connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM shift_hour_prices").fetchone()[0] == 1
    journal.batch_edit("dispatcher", [first], {"employee": "vera"})
    with journal._connection() as conn:
        assert conn.execute("SELECT kopecks FROM shift_hour_prices ORDER BY id DESC").fetchone()[0] is None


def test_batch_validates_licence_and_employment_for_each_date(desk):
    journal, data, _ = desk
    selections = _two(journal, data)
    journal.set_categories("admin", "default", "vera", ["truck"], licences={
        "road": dict(marks=["C"], since="2026-01-01", until="2026-10-12")})
    with pytest.raises(ValueError, match="удостоверения"):
        journal.batch_edit("dispatcher", selections, {"employee": "vera"})
    journal.set_categories("admin", "default", "vera", ["truck"], licences={
        "road": dict(marks=["C"], since="2026-01-01", until="2026-12-31")})
    journal.save_reference("admin", "organization", "North")
    employer = next(row["id"] for row in journal.references("admin") if row["name"] == "North")
    journal.save_employment("admin", organization_id="default", employee="vera", employer_id=employer,
                            hired_on="2026-10-12", dismissed_on="2026-10-12")
    with pytest.raises(ValueError, match="не оформлен"):
        journal.batch_edit("admin", selections, {"employee": "vera"})
    assert all(journal.get("admin", key)["revision"] == 1 for key, _ in selections)


def test_batch_keeps_work_pricing_private_and_rejects_incompatible_sites(desk):
    journal, data, _ = desk
    journal.save_reference("admin", "workplace", data["workplace"])
    rate = journal.add_rate("admin", organization_id="default", work="Distance", unit="km", price="1234.56",
                            since="2026-01-01", workplace=data["workplace"])
    selections = _two(journal, dict(data, work_lines=[dict(rate_id=rate, quantity=2)]))
    with pytest.raises(ValueError, match="тариф"):
        journal.batch_edit("admin", selections, {"workplace": "Other"})
    edited = journal.batch_edit("dispatcher", selections, {"partner": "New"})
    assert all("123456" not in str(row) and "Distance" in row["work_lines"] for row in edited)
    with journal._connection() as conn:
        assert all("123456" in r[0] for r in conn.execute("SELECT work_lines FROM shifts"))


def test_batch_rejects_unsupported_or_empty_changes_and_assignments_to_attendance(desk):
    journal, data, spare = desk
    vehicle = journal.save("dispatcher", data)
    attendance = journal.save("dispatcher", dict(data, entry_type="attendance", equipment="", waybill_number="",
                                                 repair_hours=0))
    selected = [(r["id"], 1) for r in (vehicle, attendance)]
    for changes in (None, {}, {"employee": " "}, {"partner": "a" * 201}, {"status": "approved"},
                    {"workplace": "Other", "comment": "bad"}, {"equipment": spare}, {"employee": "missing"}):
        with pytest.raises(ValueError):
            journal.batch_edit("dispatcher", selected, changes)
    assert len(journal.batch_edit("admin", selected, {"employee": "vera"})) == 2


@pytest.mark.parametrize("operation", ["batch_edit", "batch_delete"])
def test_batch_checks_all_ids_revisions_and_scopes_before_writing(desk, operation):
    journal, data, _ = desk
    first, second = _two(journal, data)
    south = journal.save("admin", dict(data, employee="admin", organization="South", equipment="Van"))
    apply = getattr(journal, operation)
    args = ({"partner": "Client B"},) if operation == "batch_edit" else ()
    for bad in (None, [], [first, first], [(first[0], True)], [(first[0], 0)], [(first[0], None)],
                [(first[0],)], [(True, 1)], [(i, 1) for i in range(1, 202)], [first, (second[0], 2)],
                [first, (south["id"], 1)]):
        with pytest.raises(ValueError):
            apply("admin", bad, *args)
    with pytest.raises(PermissionError):
        apply("ivan", [first], *args)
    with pytest.raises(PermissionError):
        apply("dispatcher", [first, (south["id"], 1)], *args)
    assert len(journal.history("admin", first[0])) == 1
    assert journal.get("admin", first[0])["revision"] == 1


def test_batch_soft_delete_records_utc_and_actor(desk):
    journal, data, _ = desk
    selections = _two(journal, data)
    deleted = journal.batch_delete("dispatcher", selections)
    assert len(deleted) == 2
    for row in deleted:
        assert row["deleted"] == 1 and row["revision"] == 2
        assert datetime.fromisoformat(row["updated_at"]).utcoffset() == timedelta(0)
        event = journal.history("admin", row["id"])[-1]
        assert event["actor"] == "dispatcher" and event["action"] == "delete"
        assert event["created_at"] == row["updated_at"]
        with pytest.raises(PermissionError):
            journal.get("dispatcher", row["id"])
