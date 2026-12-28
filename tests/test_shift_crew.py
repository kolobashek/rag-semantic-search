"""Confirm rental only on reviewed drafts, not by moving anyone to another employer."""

import pytest
from test_shift_batch_edit import desk as desk


@pytest.fixture
def imported(desk):
    j, data, spare = desk
    t = "dispatcher"
    one = j.save(t, data)
    two = j.save(t, dict(data, work_date="2026-10-13", waybill_number="015"))
    j.save_reference(t, "organization", "North")
    j.save_reference(t, "organization", "Provider")
    provider = next(r["id"] for r in j.references(t) if r["name"] == "Provider")
    period = j.save_employment(t, organization_id="default", employee="ivan", employer_id=provider,
                               hired_on="2026-10-12", dismissed_on="2026-10-15")
    return j, t, data, spare, provider, period, [(one["id"], 1), (two["id"], 1)]


def test_bind_keeps_audit_actual_work_and_guards_future_by_date(imported):
    j, t, data, spare, provider, period, rows = imported
    original = j.get(t, 1)
    assert j.rental_preview(t, rows)[0]["providers"] == {provider: "Provider"}
    result = j.bind_rental(t, rows, provider)
    assert result == {"changed": [1, 2], "machines": 1, "review": 0}
    assert j.bind_rental(t, [(1, 2), (2, 2)], provider)["changed"] == []
    after = j.get(t, 1)
    assert {k for k in original if original[k] != after[k]} == {"crew_rental_id", "revision", "updated_at"}
    assert after["crew_rental_id"] == j.get(t, 2)["crew_rental_id"]
    assert "Аренда" in j.history(t, 1)[-1]["reason"]
    next_day = dict(data, work_date="2026-10-14")
    assert j.save(t, next_day)["crew_rental_id"] == after["crew_rental_id"]
    for change in (dict(work_date="2026-10-16"), dict(employee="vera"), dict(equipment=spare)):
        with pytest.raises(ValueError, match="не оформлен"):
            j.save(t, dict(next_day, **change))
    opts = dict(organization_id="default", organization="North", include_crew=True)
    assert j.shift_people(t, **opts, work_date="2026-10-14")[2]
    assert not j.shift_people(t, **opts, work_date="2026-10-16")[2]
    assert not j.shift_people("ivan", **opts, work_date="2026-10-14")[2]
    j.transition_many(t, [(1, 2), (2, 2)], "approved")
    with pytest.raises(ValueError):
        j.save_employment(t, organization_id="default", employee="ivan", employer_id=provider, period_id=period,
                          revision=1, hired_on="2026-10-13", dismissed_on="2026-10-15")
    with pytest.raises(ValueError, match="черновики"):
        j.bind_rental(t, [(1, 3)], provider)


def test_bind_scoped_rollback_and_strict_licences(imported):
    j, t, data, spare, provider, period, rows = imported
    for func in (j.rental_preview, lambda token, pairs: j.bind_rental(token, pairs, provider)):
        with pytest.raises(PermissionError):
            func("ivan", rows)
    with pytest.raises(ValueError, match="работодателя"):
        j.bind_rental(t, rows, 1234567)
    with pytest.raises(ValueError):
        j.bind_rental(t, [(1, 1), (2, 99)], provider)
    assert not j.get(t, 1)["crew_rental_id"]
    j.set_categories(t, "default", "ivan", ["truck"], licences={
        "road": dict(marks=["C"], since="2026-01-01", until="2026-10-12")})
    assert j.bind_rental(t, rows, provider)["review"] == 1
    with pytest.raises(ValueError, match="удостоверения"):
        j.transition_many(t, [(1, 2), (2, 2)], "approved")
    assert j.get(t, 1)["status"] == "draft"
    assert j.get(t, 2)["status"] == "draft"


def test_rental_warning_matches_approval_is_read_only_and_manager_only(imported):
    j, token, _, _, provider, _, rows = imported
    dates = dict(date_from="2026-10-12", date_to="2026-10-13")
    submitted = j.transition(token, *rows[1], "submitted")
    j.bind_rental(token, [rows[0]], provider)
    current, bound = j.list(token, **dates, breakdown=True)["rows"]
    assert current["id"] == submitted["id"] and current["status"] == "submitted"
    assert current["rental_mismatch"] == {"kind": "missing", "provider": "Provider"}
    assert "rental_mismatch" not in bound
    assert all("rental_mismatch" not in row for row in j.list("ivan", **dates)["rows"])
    assert "Provider" not in j.export_csv(token, **dates).decode("utf-8-sig")
    with pytest.raises(ValueError, match="аренды"):
        j.transition(token, current["id"], current["revision"], "approved")
    assert j.get(token, current["id"]) == submitted

    draft = j.transition(token, current["id"], current["revision"], "draft")
    j.bind_rental(token, [(draft["id"], draft["revision"])], provider)
    assert all("rental_mismatch" not in row for row in j.list(token, **dates)["rows"])
    j.transition(token, draft["id"], draft["revision"] + 1, "approved")


def test_rental_warning_follows_dates_and_machine_history(imported):
    j, token, data, _, provider, period, rows = imported
    dates = dict(date_from="2026-10-12", date_to="2026-10-13")
    j.bind_rental(token, [rows[0]], provider)
    machine = next(r for r in j.references(token) if r["name"] == data["equipment"])
    j.save_reference(token, "equipment", "Updated truck", record_id=machine["id"], revision=machine["revision"],
                     equipment_category="truck", licence_kind="road", licence_mark="C")
    assert j.list(token, **dates)["rows"][0]["rental_mismatch"]["kind"] == "missing"
    j.save_employment(token, organization_id="default", employee="ivan", employer_id=provider, period_id=period,
                      revision=1, hired_on="2026-10-12", dismissed_on="2026-10-12")
    assert all("rental_mismatch" not in row for row in j.list(token, **dates)["rows"])
    with pytest.raises(ValueError, match="нет периода работы"):
        j.transition(token, *rows[1], "approved")


def test_rental_warning_distinguishes_revoked_and_replaced_crew(imported):
    j, token, data, _, provider, _, rows = imported
    dates = dict(date_from="2026-10-12", date_to="2026-10-13")
    j.bind_rental(token, rows, provider)
    j.transition(token, rows[0][0], 2, "approved")
    issuer = next(r["id"] for r in j.references(token) if r["name"] == "North")

    def change(pairs):
        machine = next(r for r in j.references(token) if r["name"] == data["equipment"])
        j.save_reference(token, "equipment", "Truck", record_id=machine["id"], revision=machine["revision"],
                         registration_number="A1", equipment_category="truck", licence_kind="road",
                         licence_mark="C", crew_rentals=pairs)
        pending, approved = j.list(token, **dates)["rows"]
        assert "rental_mismatch" not in approved
        with pytest.raises(ValueError, match="аренды"):
            j.transition(token, pending["id"], pending["revision"], "approved")
        return pending["rental_mismatch"]

    assert change([])["kind"] == "inactive"
    assert change([(issuer, "ivan")])["kind"] == "changed"


def test_direct_employment_overrides_active_crew_on_shift_date(imported):
    j, token, _, _, provider, _, rows = imported
    j.bind_rental(token, [rows[0]], provider)
    issuer = next(r["id"] for r in j.references(token) if r["name"] == "North")
    j.save_employment(token, organization_id="default", employee="ivan", employer_id=issuer, hired_on="2026-10-13")
    current = j.list(token, date_from="2026-10-13", date_to="2026-10-13")["rows"][0]
    assert "rental_mismatch" not in current
    j.transition(token, *rows[1], "approved")
