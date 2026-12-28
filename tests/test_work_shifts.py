from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from types import SimpleNamespace

import pytest

from rag_catalog.core.work_shifts import WorkShiftJournal, _minutes


@pytest.fixture
def journal(tmp_path):
    users = {name: dict(username=name, display_name=name.title(), role=role, status="active")
             for name, role in (("admin", "admin"), ("alice", "driver"), ("bob", "driver"), ("dispatcher", "dispatcher"))}
    auth = SimpleNamespace(get_user_by_session=lambda token: users.get(token),
                           get_user=lambda username: users.get(username), list_users=lambda: list(users.values()))
    return WorkShiftJournal(tmp_path / "shifts.db", auth)


@pytest.fixture
def payload():
    return dict(work_date="2026-10-06", shift_number=1, organization="Specmash", equipment="Truck A",
                workplace="Site A", partner="Customer", waybill_number="001", hours=8.5, breaks=0.5, comment="")


def listing(journal, token="alice", **kwargs):
    return journal.list(token, date_from="2026-10-01", date_to="2026-10-31", **kwargs)


@pytest.mark.parametrize("repair", [True, False])
def test_customer_driver_can_work_elsewhere(journal, payload, repair):
    token = "dispatcher"
    bill = journal.save(token, dict(payload, employee="alice", assigned_employee="bob"))
    journal.transition(token, bill["id"], 1, "approved")
    work = dict(payload, employee="bob", workplace="Site B", entry_type="attendance",
                equipment="", waybill_number="", hours=0 if repair else 9, repair_hours=9 if repair else 0)
    if not repair:
        journal.save_reference(token, "equipment", "Truck B", organization_id="default",
                               equipment_category="truck", licence_kind="road", licence_mark="C")
        journal.set_categories(token, "default", "bob", ["truck"], licences={
            "road": dict(marks=["C"], since="2026-01-01", until="2030-01-01")})
        work.update(entry_type="vehicle", equipment="Truck B", waybill_number="002")
    old = journal.save(token, dict(work, work_date="2026-10-05"))
    source = old["id"], old["revision"]
    check = dict(organization_id="default", work_date=payload["work_date"], shift_number=1)
    assert "разных ролях" in journal.conflict_preview(token, **check, employee="bob")
    assert journal.conflict_preview(token, **check, assigned_employee="bob") == "сотрудник"
    assert journal.conflict_preview(token, **check, employee="alice") == "сотрудник"
    assert journal.conflict_preview(token, **check, employee="bob", equipment="Truck A") == "техника"
    copy = journal.save(token, work, copy_from=source)
    journal.transition(token, copy["id"], 1, "approved")
    assert journal.get(token, bill["id"])["employee"] == "alice"
    with pytest.raises(ValueError, match="пересекается со сменой"):
        journal.save(token, dict(work, workplace="Site C", waybill_number="" if repair else "003"), copy_from=source)


def test_journal_global_multi_sort_filter_and_totals(journal, payload):
    for driver, place, bill, hours in [
        ("alice", "Яма", "11", 2), ("alice", "Ёлка", "10", 4),
        ("bob", "Ёлка", "1", 1), ("alice", "Ёлка", "2", 12),
    ]:
        journal.save("dispatcher", dict(payload, employee=driver, equipment="Т-" + bill,
                     workplace=place, waybill_number=bill, hours=hours, repair_hours=1))
    order = ("workplace", "-employee_name", "waybill_number")
    pages = [listing(journal, "admin", offset=i, limit=2, sort_by=order) for i in (0, 2)]
    assert [r["waybill_number"] for p in pages for r in p["rows"]] == ["1", "2", "10", "11"]
    result = listing(journal, "dispatcher", breakdown=True, workplace="Ёлка", limit=1)
    assert result["count"] == 3 and result["workplaces"] == ["Ёлка", "Яма"]
    assert [(r["employee"], r["count"], r["work_minutes"], r["repair_minutes"])
            for r in result["groups"]] == [("alice", 2, 960, 120), ("bob", 1, 60, 60)]
    assert listing(journal, "bob", breakdown=True)["workplaces"] == ["Ёлка"]
    for key in ("work_date", "status_label", "shift_number", "organization", "equipment", "partner",
                "hours", "repair", "breaks", "extra_time", "trips", "conflict"):
        assert len(listing(journal, "admin", sort_by=("-" + key,))["rows"]) == 4
    csv = journal.export_csv("dispatcher", date_from="2026-10-01", date_to="2026-10-31",
                             workplace="Ёлка", employee="alice", sort_by=("-hours",)).decode("utf-8-sig")
    assert "Яма" not in csv and csv.index("Т-2") < csv.index("Т-10")
    for bad in [("work_date", "-work_date"), ("id DESC",), ("-salary",)]:
        with pytest.raises(ValueError):
            listing(journal, "admin", sort_by=bad)


def test_journal_combined_filters_and_facets_precede_pagination_and_export(journal, payload):
    base = dict(payload, employee="alice", organization="Север", equipment="КамАЗ",
                partner="Заказчик", workplace="Участок 2", waybill_number="ПЛ-%_1", hours=11)
    alternatives = [
        {}, dict(waybill_number="пЛ-%_2", hours=12),
        dict(organization="Юг"), dict(equipment="МАЗ · гос. А123ВС"),
        dict(partner=""), dict(workplace="Участок 10"),
        dict(organization="Чужой", employee="bob"), dict(organization="Другой номер", waybill_number="ПЛ-42"),
        dict(organization="Недобор", hours=10, repair_hours=2),
    ]
    for day, changes in enumerate(alternatives, 1):
        journal.save("dispatcher", dict(base, work_date=f"2026-10-{day:02}", **changes))
    with journal._connection() as conn:
        # Legacy imports may store registration separately from the equipment label.
        conn.execute("UPDATE shifts SET registration_number=CASE WHEN equipment='КамАЗ' THEN 'К777КК' ELSE 'А123ВС' END")
    filters = dict(organization="Север", partner="Заказчик", workplace="Участок 2", equipment="КамАЗ",
                   waybill_query="л-%_", work_hours="full", sort_by=("-hours",))
    result = listing(journal, "alice", **filters, breakdown=True, limit=1)
    assert result["count"] == 2 and result["work_minutes"] == 23 * 60
    assert [r["waybill_number"] for r in result["rows"]] == ["пЛ-%_2"]
    assert result["groups"][0]["work_minutes"] == result["work_minutes"]
    assert result["workplaces"] == ["Участок 2", "Участок 10"]
    assert result["organizations"] == ["Север", "Юг"]
    assert result["partners"] == ["", "Заказчик"]
    assert result["equipment_options"] == {"КамАЗ": "КамАЗ · гос. К777КК", "МАЗ · гос. А123ВС": "МАЗ · гос. А123ВС"}
    assert listing(journal, "alice", **dict(filters, partner=""))["count"] == 1
    assert listing(journal, "alice", **dict(filters, organization="север"))["count"] == 0
    csv = journal.export_csv("alice", date_from="2026-10-01", date_to="2026-10-31", **filters).decode("utf-8-sig")
    assert len(csv.splitlines()) == 3 and csv.index("пЛ-%_2") < csv.index("ПЛ-%_1")


def test_journal_work_minutes_threshold_and_empty_selectors(journal, payload):
    for day, minutes in enumerate((659, 660, 661), 1):
        journal.save("alice", dict(payload, work_date=f"2026-10-{day:02}", hours=minutes / 60, repair_hours=2))
    for mode, expected in [("full", [660, 661]), ("partial", [659]), ("exact", [660]), ("over", [661])]:
        data = listing(journal, work_hours=mode, sort_by=("hours",))
        assert [r["work_minutes"] for r in data["rows"]] == expected
    assert listing(journal, work_hours="partial", norm_minutes=661)["count"] == 2
    journal.save("alice", dict(payload, entry_type="attendance", equipment="", workplace="", partner="", waybill_number=""))
    empty = listing(journal, equipment="", workplace="", partner="", breakdown=True)
    assert empty["count"] == 1 and empty["equipment_options"] == {"": ""}
    journal.save("alice", dict(payload, waybill_number="", equipment="Truck B"))
    assert listing(journal, has_waybill=True)["count"] == 3
    missing = listing(journal, has_waybill=False, breakdown=True)
    assert missing["count"] == 1 and missing["equipment_options"] == {"Truck B": "Truck B"}
    for invalid in [dict(work_hours="> 1"), dict(waybill_query=None), dict(equipment=["Truck A"]),
                    *(dict(norm_minutes=value) for value in (0, 1441, True, 60.5))]:
        with pytest.raises(ValueError):
            listing(journal, **invalid)


def test_column_ranges_use_whole_minutes_and_kg_before_totals_pagination_and_export(journal, payload):
    base = dict(payload, employee="alice", shift_number=2, waybill_number="LOAD-A", hours=11, breaks=14 / 60,
                repair_hours=0.5, extra_minutes={"duty": 30}, trip_count=2,
                cargo=[dict(number="1", kg=5000, unloaded_kg=6000), dict(number="2", kg=10001, unloaded_kg=10003)])
    journal.save("dispatcher", base)
    journal.save("dispatcher", dict(base, work_date="2026-10-07", waybill_number="LOAD-B", hours=661 / 60,
                 repair_hours=31 / 60, breaks=0.25, extra_minutes={"duty": 31}, trip_count=1,
                 cargo=[dict(number="3", kg=15002, unloaded_kg=16004)]))
    journal.save("dispatcher", dict(base, shift_number=1, waybill_number="OTHER-SHIFT"))
    journal.save("dispatcher", dict(base, work_date="2026-10-08", waybill_number="NO-WEIGHT", cargo=[]))
    journal.save("dispatcher", dict(base, work_date="2026-10-09", waybill_number="NO-UNLOAD",
                 trip_count=1, cargo=[dict(number="4", kg=15001)]))
    ranges = dict(hours=[660, 661], repair=[30, 31], breaks=[14, 15], extra_time=(30, 31), trips=(1, 2),
                  tonnes=(None, 15002), unloaded_tonnes=(16003, None))
    filters = dict(work_hours="full", shift_number=2, ranges=ranges, sort_by=("trips", "-tonnes"))
    result = listing(journal, "dispatcher", breakdown=True, limit=1, **filters)
    assert result["count"] == 2 and result["work_minutes"] == 1321
    assert result["groups"][0]["repair_minutes"] == 61 and result["break_minutes"] == 29
    assert result["rows"][0]["waybill_number"] == "LOAD-B"
    assert listing(journal, limit=1, offset=1, **filters)["rows"][0]["waybill_number"] == "LOAD-A"
    exact = dict(hours=660, repair=30, breaks=14, extra_time=30, trips=2, tonnes=15001, unloaded_tonnes=16003)
    for key, value in exact.items():
        subset = listing(journal, **dict(filters, ranges={**ranges, key: [value, value]}))
        assert [r["waybill_number"] for r in subset["rows"]] == ["LOAD-A"]
    assert listing(journal, ranges={"tonnes": [0, None]})["count"] == 4
    assert listing(journal, ranges={"unloaded_tonnes": [None, 16004]})["count"] == 3
    csv = journal.export_journal("alice", "csv", date_from="2026-10-01", date_to="2026-10-31",
                                 **filters).decode("utf-8-sig")
    assert len(csv.splitlines()) == 3 and csv.index("LOAD-B") < csv.index("LOAD-A")


def test_trip_filter_matches_derived_trips_and_zero_other_time(journal, payload):
    row = journal.save("alice", payload)
    with journal._connection() as conn:
        conn.execute("""UPDATE shifts SET work_lines='[{"work":"Груз","quantity":"3.0","unit":"trip","rate_id":1}]'
                     WHERE id=?""", (row["id"],))
    found = listing(journal, ranges={"trips": [3, 3], "extra_time": [0, 0]})
    assert found["rows"][0]["trips"] == 3
    assert not listing(journal, ranges={"trips": [None, 2]})["count"]


def test_conflict_filter_finds_authorized_neighbours_outside_all_filters(journal, payload):
    journal.save("dispatcher", dict(payload, employee="bob", shift_number=3, work_date="2026-10-05",
                 hours=3, partner="Другой", time_from="22:00", time_to="01:00"))
    journal.save("dispatcher", dict(payload, employee="alice", hours=4, time_from="00:00", time_to="04:00"))
    journal.save("dispatcher", dict(payload, employee="alice", hours=4, time_from="05:00", time_to="09:00",
                 equipment="Truck B"))
    filters = dict(date_from="2026-10-06", date_to="2026-10-06", partner="Customer", employee="alice",
                   shift_number=1, ranges={"hours": [240, 240]}, breakdown=True, sort_by=("-conflict",))
    result = journal.list("dispatcher", **filters, has_conflict=True)
    assert result["count"] == 1 and result["work_minutes"] == 240
    assert result["rows"][0]["conflict"] == "техника" and result["groups"][0]["count"] == 1
    assert result["equipment_options"] == {"Truck A": "Truck A"}
    clear = journal.list("dispatcher", **filters, has_conflict=False)
    assert clear["count"] == 1 and clear["rows"][0]["equipment"] == "Truck B"
    assert journal.list("dispatcher", **filters, limit=1)["rows"][0]["conflict"] == "техника"
    private = journal.list("alice", **filters, has_conflict=True)
    assert not private["count"] and not private["equipment_options"]
    assert journal.list("alice", **filters, has_conflict=False)["count"] == 2
    csv = journal.export_journal("alice", "csv", **filters, has_conflict=True).decode("utf-8-sig")
    assert len(csv.splitlines()) == 1


def test_reject_invalid_journal_column_filters(journal):
    for bad in [{"shift_number": 0}, {"shift_number": 4}, {"shift_number": True}, {"has_conflict": 1},
                {"review": "bogus"}, {"review": []}, {"has_waybill": 0}, {"has_waybill": False, "waybill_query": "12"},
                {"has_conflict": "false"}, {"ranges": []}, {"ranges": {"hours DESC": [1, 2]}},
                {"ranges": {"work_date": [1, 2]}}, {"ranges": {"hours": [0, 1441]}}]:
        with pytest.raises(ValueError):
            listing(journal, **bad)
    for bad in (None, (), "01", [0], [1, 2, 3], [None, None], [True, 1], [1.5, 2], [-1, 0], [4, 3], [0, 2**63]):
        with pytest.raises(ValueError):
            listing(journal, ranges={"trips": bad})


def test_export_journal_includes_later_pages_and_respects_access_filters_and_sort(journal, payload):
    from io import BytesIO

    from openpyxl import load_workbook

    for i in range(51):
        journal.save("alice", dict(payload, equipment=f"Truck {i}", waybill_number=f"WB-{i:03}"))
    journal.save("bob", dict(payload, waybill_number="WB-Private"))
    journal.save("alice", dict(payload, waybill_number="WB-Outside", workplace="Site B", equipment="Truck B"))
    filters = dict(date_from="2026-10-01", date_to="2026-10-31", workplace="Site A", sort_by=("-waybill_number",))
    expected = [f"WB-{i:03}" for i in reversed(range(51))]
    assert len(journal.list("alice", **filters)["rows"]) == 50
    book = load_workbook(BytesIO(journal.export_journal("alice", "xlsx", **filters)), read_only=True)
    assert [row[8] for row in book.active.iter_rows(min_row=3, values_only=True)] == expected
    text = journal.export_journal("alice", "txt", **filters).decode("utf-8-sig")
    assert "WB-Private" not in text and "WB-Outside" not in text
    assert text.count("WB-") == 51 and text.index(expected[0]) < text.index(expected[-1])
    with pytest.raises(ValueError):
        journal.export_journal("alice", "exe", **filters)


def test_bulk_transition_rolls_back_status_revision_and_audit(journal, payload):
    rows = [journal.save("admin", dict(payload, employee=name)) for name in ("alice", "bob")]
    first, second = versions = [(row["id"], 1) for row in rows]
    with pytest.raises(PermissionError):
        journal.transition_many("alice", versions, "approved")
    for invalid in [[], [first, first], [first, (second[0], 2)], [(0, 1)]]:
        with pytest.raises(ValueError):
            journal.transition_many("dispatcher", invalid, "approved")
    assert all(len(journal.history("admin", r["id"])) == 1 for r in rows)
    approved = journal.transition_many("dispatcher", versions, "approved")
    assert all(r["status"] == "approved" and r["revision"] == 2 for r in approved)
    reopen = [(r["id"], 2) for r in approved]
    with pytest.raises(ValueError):
        journal.transition_many("dispatcher", reopen, "draft")
    journal.transition_many("dispatcher", reopen, "draft", "Сверка")
    assert all(journal.history("admin", r["id"])[-1]["reason"] == "Сверка" for r in rows)


def test_full_shift_batch_boundary_and_last_revision_conflict(journal, payload):
    rows = [journal.save("admin", dict(payload, employee="alice", equipment=f"Truck {n}", waybill_number=str(n)))
            for n in range(1, 201)]
    versions = [(r["id"], r["revision"]) for r in rows]
    with pytest.raises(ValueError, match="до 200 смен"):
        journal.transition_many("dispatcher", versions + [(201, 1)], "approved")

    # Another operator changes only the last shift after the dispatcher made the selection.
    changed, = journal.batch_edit("admin", versions[-1:], {"partner": "New client"})
    with pytest.raises(ValueError, match="Смена №200"):
        journal.transition_many("dispatcher", versions, "approved")
    with pytest.raises(ValueError, match="Смена №200"):
        journal.batch_edit("dispatcher", versions, {"workplace": "Site B"})
    with journal._connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM shift_events").fetchone()[0] == 201
        assert conn.execute("SELECT COUNT(*) FROM shifts WHERE revision=1 AND status='draft'").fetchone()[0] == 199
    assert journal.get("admin", 200) == changed

    versions[-1] = (changed["id"], changed["revision"])
    edited = journal.batch_edit("dispatcher", versions, {"workplace": "Site B"})
    assert len(edited) == 200 and all(r["workplace"] == "Site B" for r in edited)
    approved = journal.transition_many("dispatcher", [(r["id"], r["revision"]) for r in edited], "approved")
    assert len(approved) == 200 and all(r["status"] == "approved" for r in approved)


def test_imported_cargo_and_review_visibility(journal, payload):
    data = dict(payload, hours=0, breaks=0, employee="alice", trip_count=2)
    row = journal.save("dispatcher", data)
    cargo = '[{"number":"1","kg":34900,"unloaded_kg":35300},{"number":"2","kg":37100,"unloaded_kg":37200}]'
    with journal._connection() as conn:
        conn.execute("UPDATE shifts SET cargo_lines=? WHERE id=?", (cargo, row["id"]))
        conn.execute("""INSERT INTO shift_comments(organization_id,kind,target,author,author_name,created_at,body)
                     VALUES ('default','shift',?,'import:test','Импорт','2026-10-10','Проверить: ТН')""", (str(row["id"]),))
    result = listing(journal, "admin", sort_by=("-tonnes", "unloaded_tonnes"))["rows"][0]
    assert result["review_required"] and result["trips"] == 2 and result["work_minutes"] == 0
    assert result["tonnes"] == 72 and result["unloaded_tonnes"] == 72.5
    assert "review_required" not in listing(journal)["rows"][0]
    export = journal.export_csv("admin", date_from="2026-10-01", date_to="2026-10-31").decode("utf-8-sig")
    assert "72.5" in export and "Проверить" not in export
    with pytest.raises(ValueError, match="накладным"):
        journal.save("dispatcher", dict(data, trip_count=1), shift_id=row["id"], revision=1)
    edited = journal.save("dispatcher", dict(data, hours=6), shift_id=row["id"], revision=1)
    assert edited["cargo_lines"] == cargo


def test_review_filter_matches_badges_before_pagination_totals_and_export(journal, payload):
    rows = [journal.save("dispatcher", dict(payload, employee="alice", equipment=f"Truck {n}",
                         waybill_number=f"WB-{n}", hours=n)) for n in range(1, 7)]
    with journal._connection() as conn:
        def note(n, body, author="import:test", org="default"):
            conn.execute("""INSERT INTO shift_comments(organization_id,kind,target,author,author_name,created_at,body)
                         VALUES (?,'shift',?,?,'Импорт','2026-10-10',?)""", (org, str(rows[n-1]["id"]), author, body))

        note(1, "Проверить: первый")
        note(1, "Проверить: второй")
        note(1, "Кадры: тот же")
        note(2, "Кадры: сотрудник")
        note(3, "Проверить: старое")
        note(4, "Проверить: просто комментарий", "dispatcher")
        note(4, "Проверить: другая организация", org="other")
        note(5, "Проверить: заявка")
        conn.execute("UPDATE shifts SET status='approved' WHERE id=?", (rows[2]["id"],))
        conn.execute("UPDATE shifts SET status='submitted' WHERE id=?", (rows[4]["id"],))
        conn.execute("UPDATE shifts SET employee='unresolved:1' WHERE id=?", (rows[5]["id"],))

    def bills(**filters):
        return {r["waybill_number"] for r in listing(journal, "dispatcher", **filters)["rows"]}

    assert bills(review="with") == {"WB-1", "WB-2", "WB-5", "WB-6"}
    assert bills(review="without") == {"WB-3", "WB-4"}
    assert bills(review="without", status="draft") == {"WB-4"}
    assert bills(review="check") == {"WB-1", "WB-5", "WB-6"}
    assert bills(review="hr") == {"WB-2"}
    assert bills(review="unresolved") == {"WB-6"}
    assert not bills(review="with", status="approved")
    assert bills(review="with", has_conflict=False) == {"WB-6"}
    filters = dict(review="with", status="draft", employee="alice", workplace="Site A", sort_by=("hours",))
    result = listing(journal, "admin", breakdown=True, limit=1, offset=1, **filters)
    assert result["count"] == 2 and result["work_minutes"] == 180
    assert result["groups"][0]["work_minutes"] == 180 and len(result["equipment_options"]) == 2
    assert result["rows"][0]["hr_review"] and result["rows"][0]["waybill_number"] == "WB-2"
    csv = journal.export_csv("admin", date_from="2026-10-01", date_to="2026-10-31", **filters).decode("utf-8-sig")
    assert len(csv.splitlines()) == 3 and "WB-1" in csv and "WB-2" in csv and "Кадры" not in csv
    for mode in ("with", "without", "hr", "unresolved"):
        with pytest.raises(PermissionError):
            listing(journal, "alice", review=mode)


def test_create_edit_persist_and_history(journal, payload):
    row = journal.save("alice", payload)
    assert row["work_minutes"] == 510
    assert row["break_minutes"] == 30
    result = journal.save("alice", dict(payload, hours=9), shift_id=row["id"], revision=row["revision"])
    assert result["revision"] == 2
    assert listing(WorkShiftJournal(journal.path, journal.auth))["work_minutes"] == 540
    history = journal.history("alice", row["id"])
    assert [e["action"] for e in history] == ["create", "edit"]
    assert '"work_minutes": 510' in history[0]["snapshot"]


def test_author_signatures_survive_profile_changes(journal, payload):
    from rag_catalog.ui.work_shifts_admin import shift_signatures

    row = journal.save("alice", payload)
    journal.save("dispatcher", dict(payload, hours=9, employee="alice"), shift_id=row["id"], revision=1)
    journal.auth.get_user(username="dispatcher")["display_name"] = "New name"
    events = journal.history("alice", row["id"])
    assert [e["actor_name"] for e in events] == ["Alice", "Dispatcher"]
    assert "Dispatcher (dispatcher)" in shift_signatures(events)
    assert journal.audit("admin")["rows"][0]["actor_name"] == "Dispatcher"
    with journal._connection() as conn:
        conn.execute("UPDATE shift_events SET actor_name='' WHERE actor='dispatcher'")
    assert journal.history("alice", row["id"])[-1]["actor_name"] == "New name"


@pytest.mark.parametrize(("day", "unit", "previous", "first", "last"), [
    ("2025-01-01", "day", False, "2025-01-01", "2025-01-01"),
    ("2025-01-01", "day", True, "2024-12-31", "2024-12-31"),
    ("2025-01-05", "week", False, "2024-12-30", "2025-01-05"),
    ("2025-01-06", "week", True, "2024-12-30", "2025-01-05"),
    ("2024-02-14", "month", False, "2024-02-01", "2024-02-29"),
    ("2025-01-01", "month", True, "2024-12-01", "2024-12-31"),
    ("2024-12-31", "quarter", False, "2024-10-01", "2024-12-31"),
    ("2024-02-29", "quarter", True, "2023-10-01", "2023-12-31"),
    ("2024-01-01", "year", False, "2024-01-01", "2024-12-31"),
    ("2024-02-29", "year", True, "2023-01-01", "2023-12-31"),
])
def test_calendar_period_boundaries(day, unit, previous, first, last):
    from datetime import date

    from rag_catalog.ui.work_shifts_view import _journal_period

    start, end = _journal_period(date.fromisoformat(day), unit, previous=previous)
    assert (start.isoformat(), end.isoformat()) == (first, last)


def test_saved_period_advances_but_manual_dates_stay_fixed():
    from datetime import date

    from rag_catalog.ui.work_shifts_view import _saved_dates

    today = date(2027, 1, 4)
    assert _saved_dates({"period": "week", "previous": True}, today) == (
        "week", True, "2026-12-28", "2027-01-03")
    manual = {"period": "manual", "date_from": "2026-11-03", "date_to": "2026-12-11"}
    assert _saved_dates(manual, today) == ("manual", False, "2026-11-03", "2026-12-11")
    for bad in ({}, {"period": "manual"}, dict(manual, date_from="2027-01-01"), dict(manual, date_to=None)):
        assert _saved_dates(bad, today) == ("month_to_date", False, "2027-01-01", "2027-01-04")


def test_editor_round_trips_every_whole_minute():
    for minutes in range(1441):
        assert _minutes(minutes / 60) == minutes


def test_edit_comment_keeps_minute_precision(journal, payload):
    row = journal.save("admin", dict(payload, hours=610 / 60, repair_hours=20 / 60))
    changed = journal.save("admin", dict(payload, hours=row["work_minutes"] / 60,
                           repair_hours=row["repair_minutes"] / 60, comment="Checked"),
                           shift_id=row["id"], revision=row["revision"])
    assert (changed["work_minutes"], changed["repair_minutes"], changed["comment"]) == (610, 20, "Checked")


def test_acl_covers_listing_history_export_and_writes(journal, payload):
    row = journal.save("alice", payload)
    assert listing(journal, "bob", employee="alice")["count"] == 0
    assert "Truck A" not in journal.export_csv("bob", date_from="2026-10-01", date_to="2026-10-31").decode("utf-8-sig")
    assert journal.users("bob") == {"bob": "Bob"}
    assert listing(journal, "admin")["count"] == 1
    with pytest.raises(PermissionError):
        journal.save("bob", dict(payload, employee="alice"))
    for operation in (
        lambda: journal.history("bob", row["id"]),
        lambda: journal.save("bob", payload, shift_id=row["id"], revision=1),
        lambda: journal.delete("bob", row["id"], 1),
        lambda: journal.transition("bob", row["id"], 1, "submitted"),
    ):
        with pytest.raises(PermissionError):
            operation()


def test_admin_can_record_for_employee(journal, payload):
    row = journal.save("admin", dict(payload, employee="alice"))
    assert row["employee"] == "alice"
    assert journal.history("alice", row["id"])[0]["actor"] == "admin"


@pytest.mark.parametrize("token", ["", "expired"])
def test_auth_required(journal, payload, token):
    with pytest.raises(PermissionError):
        journal.save(token, payload)
    with pytest.raises(PermissionError):
        listing(journal, token)


@pytest.mark.parametrize("change", [dict(status="disabled"), dict(must_change_password=1)])
def test_account_changes_apply_immediately(journal, payload, change):
    journal.auth.get_user_by_session("alice").update(change)
    with pytest.raises(PermissionError):
        journal.save("alice", payload)


def test_role_revocation_is_checked_on_each_operation(journal, payload):
    row = journal.save("alice", payload)
    journal.auth.get_user_by_session("admin")["role"] = "user"
    with pytest.raises(PermissionError):
        journal.transition("admin", row["id"], 1, "approved")


def test_driver_changes_invalidate_approval_and_manager_reopen_requires_reason(journal, payload):
    row = journal.save("alice", payload)
    assert row["status"] == "submitted"
    with pytest.raises(PermissionError):
        journal.transition("alice", row["id"], 1, "approved")
    journal.transition("dispatcher", row["id"], 1, "approved")
    result = journal.save("alice", dict(payload, hours=9), shift_id=row["id"], revision=2)
    assert result["status"] == "submitted"
    with pytest.raises(PermissionError):
        journal.transition("alice", row["id"], 3, "draft", "Correction")
    journal.transition("admin", row["id"], 3, "approved")
    with pytest.raises(ValueError):
        journal.transition("admin", row["id"], 4, "draft")
    journal.transition("admin", row["id"], 4, "draft", "Correction")
    assert journal.history("alice", row["id"])[-1]["reason"] == "Correction"


def test_conflicting_edit_and_delete_never_overwrite(journal, payload):
    row = journal.save("alice", payload)
    journal.save("alice", dict(payload, hours=10), shift_id=row["id"], revision=1)
    for operation in (
        lambda: journal.save("alice", payload, shift_id=row["id"], revision=1),
        lambda: journal.delete("alice", row["id"], 1),
        lambda: journal.transition("alice", row["id"], 1, "submitted"),
        lambda: journal.save("alice", payload, shift_id=row["id"]),
        lambda: journal.delete("alice", row["id"], None),
        lambda: journal.transition("alice", row["id"], None, "submitted"),
    ):
        with pytest.raises(ValueError):
            operation()
    assert listing(journal)["work_minutes"] == 600
    assert len(journal.history("alice", row["id"])) == 2


def test_duplicate_rejected_without_overwriting_and_soft_delete(journal, payload):
    row = journal.save("alice", payload)
    with pytest.raises(ValueError):
        journal.save("alice", dict(payload, equipment="TRUCK A", hours=1))
    assert listing(journal)["work_minutes"] == 510
    journal.save("bob", payload)
    journal.delete("dispatcher", row["id"], 1)
    assert listing(journal)["count"] == 0
    journal.save("alice", payload)
    with journal._connection() as conn:
        assert conn.execute("SELECT deleted FROM shifts WHERE id=?", (row["id"],)).fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM shift_events WHERE shift_id=?", (row["id"],)).fetchone()[0] == 2


def test_concurrent_duplicate_creates_one_row(journal, payload):
    def create():
        try:
            return journal.save("alice", payload)["id"]
        except ValueError:
            return None
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda _: create(), range(2)))
    assert len([result for result in results if result is not None]) == 1
    assert listing(journal)["count"] == 1


@pytest.mark.parametrize("changes", [
    {"hours": -1}, {"hours": "nan"}, {"hours": "inf"}, {"hours": 25}, {"breaks": -1},
    {"hours": 10.17}, {"hours": "0.001"}, {"repair_hours": 1.01},
    {"hours": 24, "breaks": 1}, {"shift_number": 0}, {"shift_number": True},
    {"work_date": "2026-02-30"}, {"organization": ""}, {"equipment": " "}, {"workplace": ""},
    {"comment": "a" * 2001}, {"employee": "missing"},
])
def test_validation(journal, payload, changes):
    with pytest.raises((ValueError, PermissionError)):
        journal.save("alice", dict(payload, **changes))
    assert listing(journal)["count"] == 0


def test_zero_hours_draft_cannot_be_submitted(journal, payload):
    row = journal.save("admin", dict(payload, hours=0, employee="alice"))
    with pytest.raises(ValueError):
        journal.transition("admin", row["id"], 1, "submitted")


def test_filters_pagination_and_totals(journal, payload):
    for number in range(1, 4):
        journal.save("alice", dict(payload, shift_number=number))
    result = listing(journal, limit=1, offset=1)
    assert result["count"] == 3
    assert result["work_minutes"] == 1530
    assert len(result["rows"]) == 1
    assert result["rows"][0]["shift_number"] == 2
    assert listing(journal, status="approved")["count"] == 0


def test_csv_unicode_and_formula_injection(journal, payload):
    journal.save("alice", dict(payload, organization="ООО Спецмаш", comment="  =HYPERLINK(1)"))
    csv = journal.export_csv("alice", date_from="2026-10-01", date_to="2026-10-31")
    assert csv.startswith(b"\xef\xbb\xbf")
    assert "ООО Спецмаш" in csv.decode("utf-8-sig")
    assert "'=HYPERLINK(1)" in csv.decode("utf-8-sig")


def test_failed_validation_does_not_change_input(journal, payload):
    original = deepcopy(payload)
    journal.save("alice", payload)
    assert payload == original


def test_real_session_revocation(tmp_path, monkeypatch, payload):
    from rag_catalog.core.user_auth_db import UserAuthDB

    monkeypatch.setenv("RAG_DISABLE_DEFAULT_ADMIN", "1")
    auth = UserAuthDB(str(tmp_path / "users.db"))
    auth.admin_create_user(username="alice", password="only-for-test", must_change_password=False, roles=["driver"])
    token = auth.create_session(username="alice")
    journal = WorkShiftJournal(tmp_path / "shifts.db", auth)
    journal.save(token, payload)
    assert listing(journal, token)["count"] == 1
    auth.revoke_session(token)
    with pytest.raises(PermissionError):
        listing(journal, token)


@pytest.fixture
def company_journal(tmp_path, monkeypatch):
    from rag_catalog.core.user_auth_db import UserAuthDB

    monkeypatch.setenv("RAG_DISABLE_DEFAULT_ADMIN", "1")
    auth = UserAuthDB(str(tmp_path / "staff.db"))

    def staff(name, role, org="default", platform=False):
        assert auth.admin_create_user(username=name, password="test-only-password", role=role,
                                      organization_id=org, platform_admin=platform, must_change_password=False)
        return auth.create_session(username=name)

    tokens = {"root": staff("root", "admin", platform=True)}
    assert auth.create_employee_organization(admin_username="root", name="Север", organization_id="north")["ok"]
    assert auth.create_employee_organization(admin_username="root", name="Юг", organization_id="south")["ok"]
    for name, role, org in [("mixed", "dispatcher", "north"), ("northie", "driver", "north"),
                            ("southie", "driver", "south"), ("southadmin", "admin", "south")]:
        tokens[name] = staff(name, role, org)
    assert auth.set_employee_org_roles(admin_username="root", username="mixed", organization_id="south", roles=["driver"])["ok"]
    return WorkShiftJournal(tmp_path / "shifts.db", auth), tokens


def test_mixed_org_shift_acl_for_all_operations(company_journal, payload):
    from rag_catalog.core.shift_attachments import ShiftAttachments

    journal, tokens = company_journal
    mixed, south = tokens["mixed"], tokens["southadmin"]
    north_shift = journal.save(mixed, dict(payload, organization="Север", employee="northie", equipment="North truck"))
    own_shift = journal.save(mixed, dict(payload, organization="Юг", equipment="Own truck"))
    other = journal.save(south, dict(payload, organization="Юг", employee="southie", equipment="South truck"))
    other_id = other["id"]
    assert north_shift["status"] == "draft" and own_shift["status"] == "submitted"
    assert journal.get(mixed, own_shift["id"])["organization_id"] == "south"
    assert journal.organizations(mixed) == {"north": "Север", "south": "Юг"}
    assert journal.organizations(mixed, manage=True) == {"north": "Север"}
    assert set(journal.users(mixed, organization_id="south")) == {"mixed"}
    assert "southie" not in journal.users(mixed)
    assert "northie" in journal.users(mixed, organization_id="north")
    assert {r["id"] for r in listing(journal, mixed)["rows"]} == {north_shift["id"], own_shift["id"]}
    assert [r["id"] for r in listing(journal, mixed, review="without")["rows"]] == [north_shift["id"]]
    with journal._connection() as conn:
        conn.execute("""INSERT INTO shift_comments(organization_id,kind,target,author,author_name,created_at,body)
                     VALUES ('south','shift',?,'import:test','Импорт','2026-10-10','Проверить: часы')""",
                     (str(own_shift["id"]),))
    assert listing(journal, south, review="with")["count"] == 1
    assert not listing(journal, mixed, review="with")["count"]
    assert all("review_required" not in r for r in listing(journal, mixed)["rows"])
    assert not listing(journal, mixed, employee="southie")["count"]
    south_view = listing(journal, mixed, organization="Юг", breakdown=True)
    assert south_view["organizations"] == ["Север", "Юг"]
    assert south_view["equipment_options"] == {"Own truck": "Own truck"}
    assert not listing(journal, mixed, equipment="South truck", breakdown=True)["organizations"]
    exported = journal.export_csv(mixed, date_from="2026-10-01", date_to="2026-10-31").decode("utf-8-sig")
    assert "North truck" in exported and "Own truck" in exported and "South truck" not in exported
    assert {r["shift_id"] for r in journal.audit(mixed)["rows"]} == {north_shift["id"]}
    store = ShiftAttachments(journal)
    attachment = store.add(south, other_id, "delivery", "private.pdf", b"private")
    for action in (
        lambda: journal.get(mixed, other_id), lambda: journal.history(mixed, other_id),
        lambda: journal.save(mixed, dict(payload, organization="Юг"), shift_id=other_id, revision=1),
        lambda: journal.save(mixed, dict(payload, organization="Юг", employee="southie")),
        lambda: journal.transition(mixed, own_shift["id"], 1, "approved"),
        lambda: journal.transition(mixed, other_id, 1, "approved"), lambda: journal.delete(mixed, other_id, 1),
        lambda: store.list(mixed, other_id), lambda: store.read(mixed, other_id, attachment),
        lambda: store.read(mixed, own_shift["id"], attachment),
        lambda: store.add(mixed, other_id, "wrong", "wrong.pdf", b"wrong"),
        lambda: journal.save(mixed, dict(payload, organization="Юг", organization_id="north")),
        lambda: journal.save(mixed, dict(payload, organization="unknown")),
    ):
        with pytest.raises(PermissionError):
            action()
    with pytest.raises(ValueError):
        journal.save(mixed, dict(payload, organization="Север", employee="southie"))
    journal.delete(south, other_id, 1)
    with pytest.raises(PermissionError):
        journal.history(mixed, other_id)
    assert journal.history(south, other_id)[-1]["action"] == "delete"


@pytest.mark.parametrize("offline", [True, False])
def test_employee_hire_date_is_optional_and_clearable(company_journal, offline):
    journal, tokens = company_journal
    token = tokens["mixed"]
    fields = dict(offline=offline, organization_id="north", display_name="Сотрудник")
    key = journal.save_employee(token, **fields, create=True, username="employee-date",
                                password="test-only-password", hire_date="2024-02-29")

    def person():
        return next(p for p in journal.employees(token) if p["username"] == key)

    assert person()["hire_date"] == "2024-02-29"
    journal.save_employee(token, **fields, username=key)
    assert person()["hire_date"] == "2024-02-29"
    with pytest.raises(ValueError, match="дату приёма"):
        journal.save_employee(token, offline=offline, username=key, organization_id="north",
                              display_name="Не сохранять", hire_date="2026-02-30")
    assert person()["display_name"] == "Сотрудник"
    journal.save_employee(token, **fields, username=key, hire_date="2025-11-10")
    assert person()["hire_date"] == "2025-11-10"
    if not offline:
        admin_rows = journal.auth.list_managed_employees(admin_username="root")
        assert next(r["hire_dates"] for r in admin_rows if r["username"] == key) == {"north": "2025-11-10"}
    journal.save_employee(token, **fields, username=key, hire_date="")
    assert person()["hire_date"] == ""


@pytest.mark.parametrize("offline", [True, False])
def test_assign_first_employer_in_saved_card(company_journal, offline):
    journal, tokens = company_journal
    t = tokens["mixed"]
    journal.save_reference(t, "organization", "Завод", organization_id="north")
    employer = next(r["id"] for r in journal.references(t) if r["name"] == "Завод")
    fields = dict(offline=offline, organization_id="north", display_name="Сотрудник")
    key = journal.save_employee(t, **fields, username="newbie", create=True,
                                password="test-only-password", hire_date="2024-11-11")
    with pytest.raises(ValueError, match="дату приёма"):
        journal.save_employee(t, **fields, username=key, employer_id=employer, hire_date="")
    assert not journal.employment_periods(t, "north", key)
    journal.save_employee(t, **fields, username=key, employer_id=employer, hire_date="2024-11-11")
    with pytest.raises(ValueError, match="Периоды работы"):
        journal.save_employee(t, **fields, username=key, employer_id=employer, hire_date="2023-01-01")
    periods = journal.employment_periods(t, "north", key)
    assert [(p["employer_id"], p["hired_on"]) for p in periods] == [(employer, "2024-11-11")]
    assert next(r for r in journal.employees(t) if r["username"] == key)["hire_date"] == "2024-11-11"


@pytest.mark.parametrize("offline", [True, False])
def test_employee_creation_opens_one_period_and_filters_by_start(company_journal, offline):
    journal, tokens = company_journal
    t = tokens["mixed"]
    for name in ("Альфа", "Бета"):
        journal.save_reference(t, "organization", name, organization_id="north")
    employer = next(r["id"] for r in journal.references(t) if r["name"] == "Бета")
    fields = dict(offline=offline, organization_id="north", display_name="Новый сотрудник")
    key = journal.save_employee(t, **fields, create=True, username=" Newbie ", password="test-only-password",
                                employer_id=employer, hire_date="2026-03-15")
    journal.save_employee(t, **fields, username=key, hire_date="2026-03-15")
    with pytest.raises(ValueError, match="Периоды работы"):
        journal.save_employee(t, **fields, username=key, employer_id=employer, hire_date="2026-03-16")
    periods = journal.employment_periods(t, "north", key)
    assert [(p["employer_id"], p["hired_on"], p["dismissed_on"]) for p in periods] == [(employer, "2026-03-15", "")]
    for name, day, visible in (("Бета", "2026-03-14", False), ("Бета", "2026-03-15", True),
                               ("Бета", "2027-01-01", True), ("Альфа", "2026-03-15", False)):
        assert (key in journal.users(t, organization_id="north", organization=name, work_date=day)) == visible


@pytest.mark.parametrize("offline", [True, False])
def test_initial_employment_rejects_bad_input_without_creating_employee(company_journal, offline):
    journal, tokens = company_journal
    root, t = tokens["root"], tokens["mixed"]
    for scope, kind, name in (("north", "organization", "Альфа"), ("south", "organization", "Юг"),
                              ("north", "workplace", "Объект"), ("north", "organization", "Архив")):
        journal.save_reference(root, kind, name, organization_id=scope)
    refs = {r["name"]: r for r in journal.references(root)}
    journal.save_reference(root, "organization", "Архив", organization_id="north", archived=True,
                           record_id=refs["Архив"]["id"], revision=refs["Архив"]["revision"])
    fields = dict(offline=offline, create=True, username="newbie", display_name="Не сохранять",
                  password="test-only-password", organization_id="north")
    before = journal.employees(t)
    for name, day in (("Альфа", ""), ("Альфа", "2026-02-29"), ("Юг", "2026-03-01"),
                      ("Объект", "2026-03-01"), ("Архив", "2026-03-01")):
        with pytest.raises(ValueError):
            journal.save_employee(t, **fields, employer_id=refs[name]["id"], hire_date=day)
    assert journal.employees(t) == before
    with pytest.raises(ValueError, match="логин"):
        journal.save_employee(t, **dict(fields, offline=False, username="northie"),
                              employer_id=refs["Альфа"]["id"], hire_date="2026-03-01")
    with journal._connection() as conn:
        assert not conn.execute("SELECT 1 FROM shift_employment_periods").fetchone()


@pytest.mark.parametrize("provider", ["web", "telegram", "max"])
def test_invitation_with_employment_cannot_attach_to_existing_login(company_journal, provider):
    journal, tokens = company_journal
    t = tokens["root"]
    journal.save_reference(t, "organization", "Работодатель", organization_id="north")
    employer = journal.references(t)[0]["id"]
    fields = dict(organization_id="north", display_name="Приглашённый", provider=provider,
                  employer_id=employer, roles=["driver"], hire_date="2026-03-01")
    assert not journal.invite_employee(t, **fields, username="northie")["ok"]
    assert journal.employment_periods(t, "north", "northie") == []
    assert journal.invite_employee(t, **fields, username=" Newbie ")["ok"]
    period, = journal.employment_periods(t, "north", "newbie")
    assert (period["employer_id"], period["hired_on"], period["dismissed_on"]) == (employer, "2026-03-01", "")


def test_legacy_offline_staff_gets_blank_hire_date(company_journal):
    journal, tokens = company_journal
    key = journal.save_employee(tokens["mixed"], offline=True, organization_id="north",
                                display_name="Без логина", create=True)
    with journal._connection() as conn:
        conn.execute("ALTER TABLE shift_staff DROP COLUMN hire_date")
    upgraded = WorkShiftJournal(journal.path, journal.auth)
    person = next(p for p in upgraded.employees(tokens["mixed"]) if p["username"] == key)
    assert person["display_name"] == "Без логина"
    assert person["hire_date"] == ""


def test_assignment_review_is_scoped_and_never_waives_restrictions(company_journal, payload):
    j, tokens = company_journal
    t, org = tokens["mixed"], "north"
    for name in ("База", "Другой работодатель"):
        j.save_reference(t, "organization", name, organization_id=org)
    j.save_reference(t, "equipment", "Бульдозер", organization_id=org, equipment_category="dozer")
    refs = {r["name"]: r for r in j.references(t)}
    for person, company in (("northie", "Другой работодатель"), ("mixed", "База")):
        j.save_employment(t, organization_id=org, employee=person, employer_id=refs[company]["id"], hired_on="2020-01-01")
        j.set_categories(t, org, person, ["dozer"], licences={
            "tractor": dict(marks=["E"], since="2020-01-01", until="2026-07-01" if person == "northie" else "2030-07-01")})
    scope = dict(organization_id=org, organization="База", equipment="Бульдозер", work_date="2026-11-11")
    check = j.assignment_review(t, **scope, query="NORTH")
    result, = check["people"]
    assert "категория прав" in check["machine_issue"]
    assert "Другой работодатель" in result["reasons"][0] and "01.07.2026" in result["notes"][0]
    assert not j.assignment_review(t, **scope, query="southie")["people"]
    assert not j.assignment_review(t, **scope, query="")["people"]
    with pytest.raises(PermissionError):
        j.assignment_review(tokens["northie"], **scope, query="north")
    with pytest.raises(PermissionError):
        j.assignment_review(t, **dict(scope, organization_id="south"), query="south")
    values = dict(payload, **scope, employee="mixed", assigned_employee="northie")
    with pytest.raises(ValueError, match="не оформлен"):
        j.save(t, values, require_equipment_category=True)
    j.save_employment(t, organization_id=org, employee="northie", employer_id=refs["База"]["id"], hired_on="2026-11-11")
    with pytest.raises(ValueError, match="справочнике"):
        j.save(t, values, require_equipment_category=True)
    machine = refs["Бульдозер"]
    j.save_reference(t, "equipment", "Бульдозер", record_id=machine["id"], revision=machine["revision"],
                     organization_id=org, equipment_category="dozer", licence_kind="tractor", licence_mark="E")
    with pytest.raises(ValueError, match="удостоверения"):
        j.save(t, values, require_equipment_category=True)
    j.set_categories(t, org, "northie", ["dozer"], licences={
        "tractor": dict(marks=["E"], since="2026-07-02", until="2030-01-01")})
    assert not j.assignment_review(t, **scope, query="north")["people"][0]["reasons"]
    assert j.save(t, values, require_equipment_category=True)["assigned_employee"] == "northie"


def test_actual_and_customer_rosters_are_independent_and_rechecked(company_journal, payload):
    j, tokens = company_journal
    dispatch, org = tokens["mixed"], "north"
    for name in ("Альфа", "Бета"):
        j.save_reference(dispatch, "organization", name, organization_id=org)
    employers = {r["name"]: r["id"] for r in j.references(dispatch)}
    j.save_reference(dispatch, "equipment", payload["equipment"], organization_id=org,
                     equipment_category="dozer", licence_kind="tractor", licence_mark="E")
    other = j.save_employee(dispatch, organization_id=org, create=True, offline=True, display_name="Другой работодатель",
                            categories=["dozer"], employer_id=employers["Бета"], hire_date="2020-01-01",
                            licences={"tractor": dict(marks=["E"], since="2020-01-01", until="2026-06-30")})
    unlinked = j.save_employee(dispatch, organization_id=org, create=True, offline=True, display_name="Без периода")
    j.save_employment(dispatch, organization_id=org, employee="northie",
                      employer_id=employers["Альфа"], hired_on="2020-01-01")
    j.set_categories(dispatch, org, "northie", ["dozer"], licences={
        "tractor": dict(marks=["E"], since="2020-01-01", until="2030-01-01")})
    scope = dict(organization_id=org, organization="Альфа", work_date=payload["work_date"])
    people, roster = j.shift_people(dispatch, **scope)
    assert {other, unlinked, "northie"} <= people.keys() and set(roster) == {"northie"}
    assert "southie" not in people
    own, _ = j.shift_people(tokens["northie"], **scope)
    assert set(own) == {"northie"}
    values = dict(payload, **scope, employee=other, assigned_employee="northie")
    with pytest.raises(ValueError, match="не оформлен"):
        j.save(dispatch, dict(values, assigned_employee=""), require_equipment_category=True)
    with pytest.raises(ValueError, match="недоступен"):
        j.save(dispatch, dict(values, employee="southie"), require_equipment_category=True)
    saved = j.save(dispatch, values, require_equipment_category=True)
    updated, = j.batch_edit(dispatch, [(saved["id"], saved["revision"])], {"employee": unlinked})
    assert (updated["employee"], updated["assigned_employee"]) == (unlinked, "northie")
    j.set_categories(dispatch, org, "northie", ["dozer"], licences={
        "tractor": dict(marks=["E"], since="2020-01-01", until="2026-10-05")})
    with pytest.raises(ValueError, match="удостоверения"):
        j.transition(dispatch, updated["id"], updated["revision"], "approved")
    machine = next(r for r in j.references(dispatch) if r["kind"] == "equipment")
    j.save_reference(dispatch, "equipment", machine["name"], organization_id=org, record_id=machine["id"],
                     revision=machine["revision"], equipment_category="dozer")
    with pytest.raises(ValueError, match="требуемое удостоверение"):
        j.transition(dispatch, updated["id"], updated["revision"], "approved")
    assert j.get(dispatch, updated["id"])["status"] == "draft"


def test_rental_scope_revision_and_revocation(company_journal, payload):
    j, tokens = company_journal
    t = tokens["mixed"]
    j.save_reference(t, "organization", "База", organization_id="north")
    issuer = next(r["id"] for r in j.references(t) if r["name"] == "База")
    machine = dict(organization_id="north", equipment_category="truck", licence_kind="road", licence_mark="C")
    def bind(token, pairs, **extra):
        j.save_reference(token, "equipment", "Truck A", **machine, crew_rentals=pairs, **extra)
    with pytest.raises(PermissionError):
        bind(tokens["northie"], [(issuer, "northie")])
    with pytest.raises(ValueError, match="недоступен"):
        bind(t, [(issuer, "southie")])
    with pytest.raises(ValueError, match="арендатора"):
        bind(t, [(9999, "northie")])
    j.set_categories(t, "north", "northie", ["truck"], licences={
        "road": dict(marks=["C"], since="2020-01-01", until="2030-01-01")})
    bind(t, [(issuer, "northie")])
    ref = next(r for r in j.references(t) if r["kind"] == "equipment")
    assert ref["crew_rentals"][0]["employee"] == "northie"
    actual = j.save_employee(t, organization_id="north", create=True, offline=True, display_name="Машинист")
    values = dict(payload, organization_id="north", organization="База", employee=actual, assigned_employee="northie")
    with pytest.raises(ValueError, match="не оформлен"):
        j.save(tokens["northie"], dict(values, employee="northie", assigned_employee=""))
    row = j.save(t, values)
    bind(t, [], record_id=ref["id"], revision=ref["revision"])
    with pytest.raises(ValueError, match="Справочник изменён"):
        bind(t, [(issuer, "northie")], record_id=ref["id"], revision=ref["revision"])
    with pytest.raises(ValueError, match="аренды"):
        j.transition(t, row["id"], row["revision"], "approved")
    with pytest.raises(ValueError, match="не оформлен"):
        j.save(t, values, shift_id=row["id"], revision=row["revision"])


def test_copy_is_a_guarded_new_draft_and_never_mutates_source(company_journal, payload):
    j, tokens = company_journal
    dispatch, org = tokens["mixed"], "north"
    j.save_reference(dispatch, "equipment", "Truck A", organization_id=org,
                     equipment_category="truck", licence_kind="road", licence_mark="C")
    j.set_categories(dispatch, org, "northie", ["truck"], licences={
        "road": dict(marks=["C"], since="2026-01-01", until="2030-01-01")})
    values = dict(payload, organization_id=org, organization="Север", employee="northie",
                  time_from="22:00", time_to="06:00", repair_hours=2)
    original = j.save(dispatch, values)
    approved = j.transition(dispatch, original["id"], original["revision"], "approved")
    source = (approved["id"], approved["revision"])
    with pytest.raises(PermissionError):
        j.save(tokens["northie"], values, copy_from=source)
    with pytest.raises(ValueError, match="новая смена"):
        j.save(dispatch, values, shift_id=source[0], revision=source[1], copy_from=source)
    with pytest.raises(ValueError, match="уже изменена"):
        j.save(dispatch, values, copy_from=(source[0], original["revision"]))
    for number in ("001", " 001 ", ""):
        with pytest.raises(ValueError, match="Измените номер или дату"):
            j.save(dispatch, dict(values, waybill_number=number, shift_number=2), copy_from=source)
    for patch in (dict(waybill_number="002"), dict(work_date="2026-10-07", time_from="05:59")):
        with pytest.raises(ValueError, match="пересекается со сменой"):
            j.save(dispatch, dict(values, **patch), copy_from=source)
    assert len(listing(j, dispatch)["rows"]) == 1
    next_day = dict(values, work_date="2026-10-07", time_from="06:00", time_to="14:00")
    created = j.save(dispatch, next_day, copy_from=source)
    assert created["id"] != approved["id"] and created["status"] == "draft"
    assert created["waybill_number"] == "001" and created["repair_minutes"] == 120
    with pytest.raises(ValueError, match="путевой с таким номером"):
        j.save(dispatch, next_day, copy_from=source)
    with pytest.raises(ValueError, match="пересекается со сменой"):
        j.save(dispatch, dict(next_day, waybill_number="002"), copy_from=source)
    assert j.get(dispatch, approved["id"]) == approved
    assert len(j.history(dispatch, approved["id"])) == 2
    assert j.history(dispatch, created["id"])[0]["reason"] == f"Копия смены №{approved['id']}"


def test_approved_shift_preserves_employment_for_both_people(company_journal, payload):
    j, tokens = company_journal
    dispatch = tokens["mixed"]
    for name in ("Альфа", "Бета"):
        j.save_reference(dispatch, "organization", name, organization_id="north")
    refs = {r["name"]: r["id"] for r in j.references(dispatch)}
    other = j.save_employee(dispatch, organization_id="north", create=True, offline=True, display_name="Назначенный")
    shared = dict(organization_id="north", employer_id=refs["Альфа"], hired_on="2026-10-01")
    staff = ("northie", other)
    periods = [j.save_employment(dispatch, employee=p, **shared) for p in staff]
    j.save_reference(dispatch, "equipment", payload["equipment"], organization_id="north",
                     equipment_category="truck", licence_kind="road", licence_mark="C")
    j.set_categories(dispatch, "north", other, ["truck"], licences={
        "road": dict(marks=["C"], since="2026-01-01", until="2030-01-01")})
    shift = j.save(dispatch, dict(payload, organization_id="north", organization="Альфа",
                                  employee=staff[0], assigned_employee=other))
    j.transition(dispatch, shift["id"], shift["revision"], "approved")
    link = f'смена №{shift["id"]} от 06.10.2026, путевой №001'
    for employee, period in zip(staff, periods):
        existing = dict(shared, employee=employee, period_id=period, revision=1)
        for change in (dict(dismissed_on="2026-10-05"), dict(hired_on="2026-10-07"),
                       dict(employer_id=refs["Бета"])):
            with pytest.raises(ValueError, match=link):
                j.save_employment(dispatch, **(existing | change))
        with pytest.raises(ValueError, match=link):
            j.save_employee(dispatch, offline=employee == other, username=employee, organization_id="north",
                            display_name="Без изменений", hire_date="2026-10-07")
        j.save_employment(dispatch, **existing, dismissed_on="2026-10-06")
        j.save_employment(dispatch, employee=employee, **dict(shared, hired_on="2026-10-09"))
        j.save_employment(dispatch, employee=employee, **dict(shared, employer_id=refs["Бета"]))
    draft = j.save(dispatch, dict(payload, organization_id="north", organization="Бета", shift_number=2,
                                   employee=staff[0], assigned_employee=other))
    period = next(p for p in j.employment_periods(dispatch, "north", other) if p["employer_id"] == refs["Бета"])
    j.save_employment(dispatch, organization_id="north", employee=other, employer_id=refs["Бета"],
                      hired_on="2026-10-07", period_id=period["id"], revision=period["revision"])
    with pytest.raises(ValueError, match="Назначенный: нет периода работы"):
        j.transition(dispatch, draft["id"], draft["revision"], "approved")
    with pytest.raises(ValueError, match=link):
        j.save_reference(dispatch, "organization", "Другое", record_id=refs["Альфа"], revision=1, organization_id="north")


def test_dated_employment_rosters_and_stale_shift_validation(company_journal, payload):
    journal, tokens = company_journal
    t = tokens["mixed"]
    for name in ("Альфа", "Бета"):
        journal.save_reference(t, "organization", name, organization_id="north")
    refs = {r["name"]: r["id"] for r in journal.references(t)}
    offline = journal.save_employee(t, organization_id="north", offline=True, create=True, display_name="Рабочий")

    def period(name, start, end="", employee="northie", **kw):
        return journal.save_employment(t, organization_id="north", employee=employee, employer_id=refs[name],
                                       hired_on=start, dismissed_on=end, **kw)

    def people(name, day):
        return set(journal.users(t, organization_id="north", organization=name, work_date=day))

    assert people("Альфа", "2026-10-06") == set()
    period("Альфа", "2026-10-01", "2026-10-06")
    period("Бета", "2026-10-04", "2026-10-11")
    second = period("Альфа", "2026-10-10")
    period("Бета", "2026-10-01", employee=offline)
    assert people("Альфа", "2026-10-01") == {"northie"}
    assert people("Альфа", "2026-10-06") == {"northie"}
    assert people("Альфа", "2026-10-07") == set()
    assert people("Бета", "2026-10-06") == {"northie", offline}
    assert people("Альфа", "2026-10-10") == {"northie"}
    assert people("Бета", "2026-10-12") == {offline}
    for start, end in [("2026-10-06", "2026-10-09"), ("2026-09-30", ""), ("2027-01-01", "")]:
        with pytest.raises(ValueError, match="пересекаться"):
            period("Альфа", start, end)
    with pytest.raises(ValueError, match="раньше"):
        period("Альфа", "2026-10-09", "2026-10-08")
    with pytest.raises(ValueError, match="дату"):
        period("Альфа", "")
    with pytest.raises(ValueError, match="недоступен"):
        period("Альфа", "2026-10-10", employee="southie")
    with pytest.raises(PermissionError):
        journal.employment_periods(tokens["northie"], "north", "northie")
    with pytest.raises(PermissionError):
        journal.save_employment(tokens["northie"], organization_id="north", employee="northie",
                                employer_id=refs["Альфа"], hired_on="2026-10-07")

    shift = dict(payload, organization_id="north", organization="Альфа", employee="northie")
    with pytest.raises(ValueError, match="не оформлен"):
        journal.save(t, dict(shift, assigned_employee=offline))
    with pytest.raises(ValueError, match="не оформлен"):
        journal.save(t, dict(shift, work_date="2026-10-07"))
    saved = journal.save(t, dict(shift, work_date="2026-10-11"))
    period("Альфа", "2026-10-10", "2026-10-10", period_id=second, revision=1)
    with pytest.raises(ValueError, match="изменён"):
        period("Альфа", "2026-10-10", period_id=second, revision=1)
    assert journal.get(t, saved["id"])["employee"] == "northie"
    with pytest.raises(ValueError, match="не оформлен"):
        journal.save(t, dict(shift, work_date="2026-10-11", shift_number=2))
    journal.save_reference(t, "organization", "Новое имя", organization_id="north",
                           record_id=refs["Альфа"], revision=1)
    assert people("Новое имя", "2026-10-01") == {"northie"}
    assert len(journal.employment_periods(t, "north", "northie")) == 3


def test_batch_equipment_is_atomic_scoped_and_preserves_numbers(company_journal):
    j, tokens = company_journal
    t = tokens["mixed"]
    for plate, mark in [("A1", "C"), ("B2", "D")]:
        j.save_reference(t, "equipment", "Машина", organization_id="north", registration_number=plate,
                         fleet_number=plate[-1], equipment_category="truck", licence_kind="road", licence_mark=mark)
    j.save_reference(t, "partner", "Покупатель", organization_id="north")
    j.save_reference(tokens["root"], "equipment", "Другая", organization_id="south")

    def machines():
        return [r for r in j.references(t) if r["kind"] == "equipment" and r["organization_id"] == "north"]

    original = machines()
    versions = [(r["id"], r["revision"]) for r in original]
    patch = dict(equipment_category="dozer", licence_kind="tractor", licence_mark="E")
    with pytest.raises(ValueError, match="до 50 разных единиц техники"):
        j.batch_equipment(t, [(n, 1) for n in range(1, 52)], patch)
    with pytest.raises(PermissionError):
        j.batch_equipment(tokens["northie"], versions, patch)
    with pytest.raises(ValueError):
        j.batch_equipment(t, versions, {"name": "Переименовать"})
    with pytest.raises(ValueError):
        j.batch_equipment(t, versions, {"licence_mark": "AI"})
    with pytest.raises(ValueError, match="уже изменена"):
        j.batch_equipment(t, [versions[0], (versions[1][0], 99)], patch)
    for other in (r for r in j.references(t) if r not in original):
        with pytest.raises(PermissionError):
            j.batch_equipment(t, [versions[0], (other["id"], other["revision"])], patch)
    assert machines() == original
    assert j.batch_equipment(t, versions, patch) == 2
    assert machines() == [dict(r, **patch, revision=r["revision"]+1) for r in original]
    current = machines()
    assert j.batch_equipment(t, [(r["id"], r["revision"]) for r in current], {"licence_mark": "C"}) == 2
    assert machines() == [dict(r, licence_mark="C", revision=r["revision"]+1) for r in current]


def test_company_references_directory_and_driver_management(company_journal):
    journal, tokens = company_journal
    mixed = tokens["mixed"]
    for token, org in [(mixed, "north"), (tokens["southadmin"], "south")]:
        journal.save_reference(token, "equipment", "Машина", organization_id=org)
    south_ref = next(r for r in journal.references(mixed) if r["organization_id"] == "south")
    journal.save_reference(tokens["southadmin"], "equipment", "Архив юга", record_id=south_ref["id"],
                           organization_id="south", revision=1, archived=True)
    assert {r["name"] for r in journal.references(mixed, archived=True)} == {"Машина"}
    for org, error in [("north", ValueError), ("south", PermissionError)]:
        with pytest.raises(error):
            journal.save_reference(mixed, "equipment", "rename", organization_id=org, record_id=south_ref["id"], revision=2)
    with pytest.raises(PermissionError):
        journal.save_reference(tokens["root"], "equipment", "Ghost", organization_id="not_a_company")
    journal.save_employee(mixed, username="hired", display_name="Новый", organization_id="north",
                          create=True, password="only-for-test-12345")
    assert journal.auth.get_user(username="hired")["organization_ids"] == ["north"]
    staff = {p["username"]: p for p in journal.employees(mixed)}
    assert "southie" not in staff and staff["hired"]["editable"] and not staff["mixed"]["editable"]
    journal.save_employee(mixed, username="hired", display_name="Изменён", organization_id=staff["hired"]["organization_ids"][0])
    with pytest.raises(PermissionError):
        journal.save_employee(mixed, username="southie", display_name="Forbidden", organization_id="south")


def test_legacy_shift_name_colliding_with_new_org_keeps_original_scope(company_journal, payload):
    journal, tokens = company_journal
    original = journal.save(tokens["root"], dict(payload, organization="Старая компания"))
    assert original["organization_id"] == "default"
    assert journal.auth.create_employee_organization(admin_username="root", name="Старая компания", organization_id="later")["ok"]
    edited = journal.save(tokens["root"], dict(payload, organization="Старая компания", comment="Исправление"),
                          shift_id=original["id"], revision=1)
    assert edited["organization_id"] == "default"
    with pytest.raises(PermissionError):
        journal.save(tokens["root"], dict(payload, organization="Старая компания", organization_id="later"),
                     shift_id=original["id"], revision=2)
    newer = journal.save(tokens["root"], dict(payload, organization="Старая компания", shift_number=2))
    assert newer["organization_id"] == "later"


def test_upgrade_assigns_existing_shifts_and_archived_reference_to_default(company_journal, payload):
    journal, tokens = company_journal
    old = journal.save(tokens["root"], payload)
    with journal._connection() as conn:
        # A pre-organization database did not yet have issuer-aware delivery guards.
        for action in ("INSERT", "UPDATE"):
            conn.execute(f"DROP TRIGGER guard_add_to_sent_{action}")
        conn.execute("ALTER TABLE shifts DROP COLUMN organization_id")
        conn.execute("DROP TABLE shift_references")
        conn.execute("""CREATE TABLE shift_references(id INTEGER PRIMARY KEY, kind TEXT NOT NULL,
                     name TEXT NOT NULL, name_key TEXT NOT NULL, archived INTEGER NOT NULL DEFAULT 0,
                     revision INTEGER NOT NULL DEFAULT 1, UNIQUE(kind,name_key))""")
        conn.execute("INSERT INTO shift_references VALUES(31,'equipment','История','история',1,4)")
    reopened = WorkShiftJournal(journal.path, journal.auth)
    with reopened._connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' AND name LIKE 'guard_add_to_sent_%'").fetchone()[0] == 2
    assert reopened.get(tokens["root"], old["id"])["organization_id"] == "default"
    assert reopened.references(tokens["root"], archived=True) == [{
        "id": 31, "kind": "equipment", "name": "История", "name_key": "история",
        "organization_id": "default", "archived": 1, "revision": 4,
        "equipment_name": "", "registration_number": "", "fleet_number": "", "working_name": "", "equipment_category":"",
        "licence_kind":"", "licence_mark":"",
    }]
    assert not reopened.references(tokens["mixed"], archived=True)
    with pytest.raises(PermissionError):
        reopened.get(tokens["mixed"], old["id"])
