"""Journal option counters must predict the number of records after a click."""

from contextlib import contextmanager

import pytest
from test_work_shifts import company_journal as company_journal
from test_work_shifts import journal as journal
from test_work_shifts import payload as payload

PERIOD = {"date_from": "2026-10-01", "date_to": "2026-10-31"}


def test_counts_ignore_only_their_own_condition_before_paging(journal, payload):
    fields = {
        "workplace": ("workplace", "Site A", "Site B"),
        "equipment": ("equipment", "Truck A", "Truck B"),
        "employee_name": ("employee", "alice", "bob"),
        "organization": ("organization", "Specmash", "Other"),
        "partner": ("partner", "Customer", "Other"),
        "status_label": ("status", "draft", "submitted"),
        "shift_number": ("shift_number", 1, 2),
    }
    selected = {name: value for name, value, _ in fields.values()}
    filters = dict(PERIOD, **selected, sort_by=("-hours",), has_waybill=True, waybill_query="пл-",
                   ranges={"hours": [480, 540]})
    # Two matches, then one alternative per field. Repeated numbers still represent two rows.
    variants = [{}, {}, *({name: other} for name, _, other in fields.values()),
                {"hours": 3}, {"waybill_number": ""}, {"waybill_number": "201"}, {"work_date": "2026-11-01"}]
    for i, patch in enumerate(variants, 1):
        params = dict(payload, employee="alice", work_date=f"2026-10-{i:02}", waybill_number="ПЛ-42")
        params.update(patch)
        status = params.pop("status", "draft")
        row = journal.save("dispatcher", params)
        if status != "draft":
            journal.transition("dispatcher", row["id"], 1, status)
    page = journal.list("dispatcher", **filters, limit=1, offset=1, breakdown=True)
    assert page["count"] == 2 and len(page["rows"]) == 1
    counts = journal.filter_counts("dispatcher", **filters)
    assert counts.keys() == fields.keys() | {"driver_group"}
    assert counts["driver_group"] == {"__none__": 2}
    for key, (name, value, other) in fields.items():
        expected = {value: 2, other: 1}
        if key == "status_label":
            expected[""] = 3
        assert counts[key] == expected
        for option, count in expected.items():
            assert journal.list("dispatcher", **{**filters, name: option})["count"] == count


def test_site_parts_and_conflict_filters_match_actual_site_hours(journal, payload):
    for site in ("Site A", "Site B"):
        journal.save_reference("dispatcher", "workplace", site, organization_id="default")
    parts = [dict(workplace="Site A", minutes=300), dict(workplace="Site B", minutes=180)]
    journal.save("dispatcher", dict(payload, employee="alice", hours=8, workplace_parts=parts))
    filters = dict(PERIOD, has_conflict=False)
    counts = journal.filter_counts("dispatcher", **filters)
    assert counts["workplace"] == {"Site A": 1, "Site B": 1}
    assert counts["employee_name"] == {"alice": 1}
    assert counts["status_label"] == {"": 1, "draft": 1}
    # The whole shift fails the hours filter. Selecting Site B nevertheless gives one match.
    filters["ranges"] = {"hours": [180, 180]}
    assert journal.list("dispatcher", **filters, breakdown=True)["count"] == 0
    assert journal.filter_counts("dispatcher", **filters)["workplace"] == {"Site B": 1}
    assert journal.list("dispatcher", **filters, workplace="Site B")["count"] == 1
    assert journal.filter_counts("dispatcher", **filters, workplace="Site A")["workplace"] == {"Site B": 1}
    assert journal.filter_counts("dispatcher", **filters, workplace="Site B")["equipment"] == {"Truck A": 1}


def test_conflicting_alternative_and_review_remain_scoped(journal, payload):
    plain = journal.save("dispatcher", dict(payload, employee="alice", equipment="Truck B", shift_number=2))
    flagged = journal.save("dispatcher", dict(payload, employee="bob", shift_number=2))
    journal.save("dispatcher", dict(payload, employee="alice", shift_number=2))
    journal.transition("dispatcher", flagged["id"], 1, "submitted")
    with journal._connection() as conn:
        for record in (plain, flagged, flagged):
            conn.execute("""INSERT INTO shift_comments(organization_id,kind,target,author,author_name,created_at,body)
                         VALUES ('default','shift',?,'import:test','Импорт','2026-10-10','Проверить: ТН')""",
                         (str(record["id"]),))
    filters = dict(PERIOD, has_conflict=True, review="check")
    assert journal.filter_counts("dispatcher", **filters, employee="alice")["employee_name"] == {"alice": 1, "bob": 1}
    assert journal.filter_counts("dispatcher", **filters, shift_number=1)["shift_number"] == {2: 2}
    assert journal.filter_counts("dispatcher", **filters, status="approved")["status_label"] == {
        "": 2, "submitted": 1, "draft": 1,
    }
    with pytest.raises(PermissionError):
        journal.filter_counts("alice", **filters)


def test_driver_counts_include_own_attendance_and_blank_values_only(journal, payload):
    journal.save("dispatcher", dict(payload, employee="bob"))
    journal.save("dispatcher", dict(payload, employee="alice", entry_type="attendance", equipment="", workplace="",
                                    waybill_number="", partner=""))
    counts = journal.filter_counts("alice", **PERIOD, employee="bob")
    assert counts["employee_name"] == {}
    assert counts["status_label"] == {"": 1, "draft": 1}
    assert counts["workplace"] == counts["equipment"] == counts["partner"] == {"": 1}
    assert journal.filter_counts("alice", **PERIOD, has_waybill=False)["status_label"] == {"": 0}
    assert journal.filter_counts("dispatcher", **PERIOD, workplace="")["employee_name"] == {"alice": 1}
    with pytest.raises(PermissionError):
        journal.filter_counts("expired", **PERIOD)


def test_mixed_org_access_never_widens_while_swapping_employee(company_journal, payload):
    journal, tokens = company_journal
    actor = tokens["mixed"]
    journal.save(actor, dict(payload, organization="Север", employee="northie", equipment="North truck"))
    journal.save(actor, dict(payload, organization="Юг", equipment="Own truck"))
    journal.save(tokens["southadmin"], dict(payload, organization="Юг", employee="southie", equipment="South truck"))
    counts = journal.filter_counts(actor, **PERIOD, employee="mixed")
    assert counts["employee_name"] == {"northie": 1, "mixed": 1}
    assert counts["organization"] == {"Юг": 1}
    assert journal.filter_counts(actor, **PERIOD, review="without")["employee_name"] == {"northie": 1}


def test_count_queries_are_separate_and_fixed_in_number(journal, payload, monkeypatch):
    for i in range(12):
        journal.save("dispatcher", dict(payload, employee="alice", equipment=f"Truck {i}"))
    queries = []
    original = journal._connection

    @contextmanager
    def trace():
        with original() as conn:
            conn.set_trace_callback(queries.append)
            yield conn

    monkeypatch.setattr(journal, "_connection", trace)
    journal.list("dispatcher", **PERIOD, limit=1, breakdown=True)
    assert not any(", count(*) FROM " in sql for sql in queries)
    queries.clear()
    result = journal.filter_counts("dispatcher", **PERIOD)
    assert result["status_label"][""] == 12
    selects = [sql for sql in queries if sql.startswith(("SELECT ", "WITH "))]
    assert 1 <= len(selects) <= 2 and all(" GROUP BY " in sql for sql in selects)
    assert not any(" LIMIT " in sql for sql in selects)
