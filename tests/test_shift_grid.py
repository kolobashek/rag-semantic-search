"""Atomic draft grid writes use the same assignment, register and time guards as shift cards."""

from datetime import date, timedelta

import pytest
from test_shift_batch_edit import desk as desk

from rag_catalog.core import shift_operations, shift_time
from rag_catalog.core.fleet import FleetRegister
from rag_catalog.core.shift_grid import GridIssues
from rag_catalog.core.waybill_documents import WaybillDocuments


@pytest.fixture
def grid(desk):
    journal, data, spare = desk
    journal.save_reference("dispatcher", "workplace", data["workplace"])
    journal.save_reference("dispatcher", "partner", data["partner"])
    line = dict(work_date="12.10.2026", shift_number="1", waybill_number="014", employee="ivan",
                organization="North", equipment=data["equipment"], workplace="Pit", partner="Client",
                hours="8:11", repair_hours="1,5", breaks="0:15")
    return journal, line, spare


def test_equipment_card_rename_preserves_shift_identity_and_prices(grid):
    journal, row, _ = grid
    store = FleetRegister(journal)
    original = row["equipment"]
    machine = next(m for m in store.machines("admin") if m["name"] == original)
    row.update(hours="8", meter_start="100", meter_hours="8", meter_end="108")
    journal.save_grid("dispatcher", "default", [row])
    snapshot = journal.get("dispatcher", 1)
    journal.add_rate("admin", organization_id="default", equipment=original, work="Рейсы", unit="trip",
                     price=25, since="2026-01-01")
    with journal._connection() as db:
        terms = dict(code="work", unit="hour", target="pay", since="2026-01-01")
        rate = shift_time.save_rate(db, "default", "admin", **terms, price=100, equipment=original)
    for plate in ("C3", "D4"):
        detail = store.detail("admin", machine["id"])
        current = store.save_machine("admin", organization_id="default", name="Truck", registration_number=plate,
                                     record_id=machine["id"], revision=detail["revision"], working_name="Blue",
                                     equipment_category="truck", licence_kind="road", licence_mark="C")
    assert journal.get("dispatcher", 1) == snapshot
    with journal._connection() as db:
        assert shift_time.rates(db, "default", "pay", "2026-10-12", current, "")["work"]["kopecks"] == 10000
        assert shift_operations.applicable_rates(db, "default", "2026-10-12", current, "")[0]["kopecks"] == 2500
        with pytest.raises(ValueError, match="уже задан"):
            shift_time.save_rate(db, "default", "admin", **terms, price=123, equipment=current)
        shift_time.save_rate(db, "default", "admin", **terms, price=110, equipment=original, previous=rate)
        assert shift_time.rates(db, "default", "pay", "2026-10-12", current, "")["work"]["kopecks"] == 11000
    with pytest.raises(ValueError, match="уже задан"):
        journal.add_rate("admin", organization_id="default", equipment=current, work="Рейсы", unit="trip",
                         price=50, since="2026-01-01")
    assert journal.conflict_preview("dispatcher", organization_id="default", work_date="2026-10-12",
                                    shift_number=1, equipment=current, employee="vera")
    query = dict(equipment=current, day="2026-10-13", shift=1)
    assert journal.grid_previous("dispatcher", "default", [query], [])[0]["end"] == "108"
    with pytest.raises(GridIssues, match="уже существует"):
        journal.save_grid("dispatcher", "default", [dict(row, equipment=current, waybill_number="020")])
    journal.save_grid("dispatcher", "default", [dict(row, equipment=current, waybill_number="020",
                                                     shift_number="2", meter_start="108", meter_end="116")])
    assert journal.get("dispatcher", 2)["equipment"] == current
    assert journal.get("dispatcher", 2)["equipment_key"] == snapshot["equipment_key"]


def test_two_shifts_distinct_pay_and_minutes(grid):
    journal, row, _ = grid
    rows = [row, dict(row, shift_number="2", waybill_number="015", employee="vera")]
    assert journal.save_grid("dispatcher", "default", rows) == 2
    first, second = journal.grid_drafts("dispatcher", [(1, 1), (2, 1)])
    assert first["work_minutes"] == 491 and first["repair_minutes"] == 90 and first["break_minutes"] == 15
    assert first["waybill_number"] == "014" and first["status"] == "draft"
    assert second["employee"] == "vera"
    with pytest.raises(GridIssues):
        journal.save_grid("dispatcher", "default", rows)
    with journal._connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM shift_events").fetchone()[0] == 2


def test_full_grid_in_reverse_order_chains_counters_without_repair(grid):
    journal, row, _ = grid
    records = [
        dict(row, work_date=str(date(2026, 1, 1) + timedelta(days=n // 2)), shift_number=str(1 + n % 2),
             waybill_number=str(n + 1).zfill(4), hours="8", repair_hours="2", meter_start=str(100 + n * 8),
             meter_hours="8", meter_end=str(108 + n * 8), carry=n > 0)
        for n in range(200)
    ]
    assert journal.save_grid("dispatcher", "default", records[::-1]) == 200
    assert len(journal.grid_drafts("dispatcher", [(n, 1) for n in range(1, 201)])) == 200
    query = dict(equipment=row["equipment"], day="2026-05-01", shift=1)
    assert journal.grid_previous("dispatcher", "default", [query], [])[0]["end"] == "1700"
    with journal._connection() as conn:
        assert tuple(conn.execute("SELECT SUM(work_minutes),SUM(repair_minutes) FROM shifts").fetchone()) == (96000, 24000)


@pytest.mark.parametrize("change, message", [
    ({"shift_number": "2"}, "путевой"), ({"waybill_number": "015"}, "уже существует"),
    ({"work_date": "31.11.2026"}, "дату"), ({"hours": "8:91"}, "часы"),
    ({"hours": "23"}, "24 часа"), ({"shift_number": "0"}, "смены"), ({"workplace": "Other"}, "Объект"),
    ({"waybill_number": "018", "employee": "vera"}, "Пересечение"),
])
def test_bad_row_rolls_back_even_when_separated_by_blanks(grid, change, message):
    journal, row, _ = grid
    with pytest.raises(GridIssues) as e:
        journal.save_grid("dispatcher", "default", [row, dict(row, **change, position=19)])
    assert message in e.value.issues[19]
    with journal._connection() as conn:
        for table in ("shifts", "shift_events"):
            assert not conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_grid_only_managed_current_drafts(grid):
    journal, row, _ = grid
    with pytest.raises(PermissionError):
        journal.save_grid("ivan", "default", [row])
    with pytest.raises(PermissionError):
        journal.save_grid("dispatcher", "south", [row])
    with pytest.raises(ValueError, match="до 200 строк"):
        journal.save_grid("dispatcher", "default", [row] * 201)
    journal.save_grid("dispatcher", "default", [row])
    journal.transition("dispatcher", 1, 1, "approved")
    with pytest.raises(ValueError, match="черновики"):
        journal.grid_drafts("dispatcher", [(1, 2)])
    for rev in (1, 2):
        with pytest.raises(GridIssues):
            journal.save_grid("dispatcher", "default", [dict(row, id=1, revision=rev)])
    assert journal.get("dispatcher", 1)["status"] == "approved"


def test_move_overlapping_range_checks_final_slots_and_rolls_back_on_collision(grid):
    journal, row, _ = grid
    journal.save_grid("dispatcher", "default", [row, dict(row, work_date="13.10.2026")])
    patches = [dict(row, id=1, revision=1, work_date="13.10.2026"),
               dict(row, id=2, revision=1, work_date="14.10.2026")]
    assert journal.save_grid("dispatcher", "default", patches) == 2
    bad = [dict(p, revision=2, work_date="16.10.2026") for p in patches]
    with pytest.raises(GridIssues):
        journal.save_grid("dispatcher", "default", bad)
    after = journal.grid_drafts("dispatcher", [(1, 2), (2, 2)])
    assert [r["work_date"] for r in after] == ["2026-10-13", "2026-10-14"]
    assert all(r["equipment_key"] == r["equipment"].casefold() for r in after)


def test_grid_preserves_details_and_checks_revision(desk):
    journal, data, _ = desk
    first = journal.save("dispatcher", dict(data, assigned_employee="ivan", trip_count=1,
                                           cargo=[dict(number="TN", kg=41000, unloaded_kg=41010)]))
    row = dict(id=first["id"], revision=1, organization="North", work_date="12.10.2026",
               shift_number="1", waybill_number="041", employee="vera", hours="7:30", repair_hours="1",
               breaks="0,5", time_from="09:00", time_to="19:00", trip_count="1",
               equipment=data["equipment"], workplace="Pit", partner="Client")
    journal.save_grid("dispatcher", "default", [row])
    after = journal.get("dispatcher", first["id"])
    assert after["revision"] == 2 and after["employee"] == "vera" and after["work_minutes"] == 450
    for field in ("assigned_employee", "comment", "cargo_lines", "extra_time", "time_from", "time_to"):
        assert after[field] == first[field]
    with pytest.raises(GridIssues):
        journal.save_grid("dispatcher", "default", [dict(row, hours="11")])
    assert journal.get("dispatcher", first["id"]) == after


def test_meter_carry_tracks_machine_and_newest_revision_only(grid):
    journal, row, spare = grid
    store = WaybillDocuments(journal)
    line = dict(row, meter_start="100,5", meter_hours="8", meter_end="108,5")
    journal.save_grid("dispatcher", "default", [line])
    form = store.draft("dispatcher", 1, "bulldozer")
    assert form["values"]["meter_end"] == "108.5"
    assert form["values"]["meter_start"] == "100.5"
    assert form["values"]["meter_hours"] == "8"
    assert not store.draft("dispatcher", 1, "dump_truck")["values"]["meter_start"]
    query = dict(equipment=line["equipment"], day="2026-10-12", shift=2)
    assert journal.grid_previous("dispatcher", "default", [query, dict(query, equipment=spare),
        dict(query, shift=1)], []) == [{"order": "2026-10-12:1", "end": "108.5"}, None, None]
    with pytest.raises(PermissionError):
        journal.grid_previous("ivan", "default", [query], [])
    for rev, value in enumerate(("109", "110")):
        store.save("dispatcher", 1, "bulldozer", {"meter_end": value}, rev, rev+1)
    assert journal.grid_previous("dispatcher", "default", [query], [])[0]["end"] == "110"
    assert journal.grid_drafts("dispatcher", [(1, 3)])[0]["meter_locked"] is True
    bad = dict(row, shift_number="2", waybill_number="020", meter_start="108,5", meter_hours="8",
               meter_end="116,5", carry=True)
    with pytest.raises(GridIssues, match="предыдущие показания"):
        journal.save_grid("dispatcher", "default", [bad])
    assert journal.save_grid("dispatcher", "default", [dict(bad, meter_start="110", meter_end="118")]) == 1
    with pytest.raises(GridIssues, match="бланке"):
        journal.save_grid("dispatcher", "default", [dict(line, id=1, revision=3)])


def test_meters_do_not_bridge_missing_reading_or_use_odometer(grid):
    journal, row, _ = grid
    journal.save_grid("dispatcher", "default", [
        dict(row, meter_start="10", meter_hours="1.75", meter_end="11.75"),
        dict(row, shift_number="2", waybill_number="015")])
    WaybillDocuments(journal).save("dispatcher", 2, "dump_truck", {"meter_end": "30100"}, 0, 1)
    query = dict(equipment=row["equipment"], day="2026-10-13", shift=1)
    assert journal.grid_previous("dispatcher", "default", [query], [])[0]["end"] == ""
    with pytest.raises(GridIssues, match="Моточасы"):
        journal.save_grid("dispatcher", "default", [dict(row, meter_start="11", meter_hours="7", meter_end="13")])


@pytest.mark.parametrize("value, expected", [
    ("9,42", 565), ("10,83", 650), ("10.42", 625), ("9:42", 582), ("1,025", 62),
])
def test_decimal_grid_durations_round_before_saving(grid, value, expected):
    journal, row, _ = grid
    journal.save_grid("dispatcher", "default", [dict(row, hours=value, repair_hours="0,42", breaks="0.83")])
    saved, = journal.grid_drafts("dispatcher", [(1, 1)])
    assert (saved["work_minutes"], saved["repair_minutes"], saved["break_minutes"]) == (expected, 25, 50)


@pytest.mark.parametrize("value", ["24,001", "-0,001", "24:01", "9:60", "NaN", "1,2.3"])
def test_invalid_grid_duration_cannot_round_into_range(grid, value):
    journal, row, _ = grid
    with pytest.raises(GridIssues):
        journal.save_grid("dispatcher", "default", [dict(row, hours=value, repair_hours="", breaks="")])
