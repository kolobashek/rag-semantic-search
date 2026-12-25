from datetime import date, timedelta

import pytest

from rag_catalog.core.fleet import FleetRegister
from rag_catalog.core.work_shifts import WorkShiftJournal


class Directory:
    def get_user_by_session(self, token):
        if token == "expired":
            return None
        role = "fleet" if token in {"other", "reset"} else token
        org = "south" if token == "other" else "north"
        return dict(username=token, status="active", roles=[role], must_change_password=token == "reset",
                    organization_roles={org: [role]}, organizations=[dict(id=org, name=org, roles=[role])],
                    organization_ids=[org])


@pytest.fixture
def fleet(tmp_path):
    journal = WorkShiftJournal(tmp_path / "work_shifts.db", Directory())
    with journal._connection() as db:
        for org in ("north", "south"):
            for name in ("Трактор", "Кран"):
                db.execute("""INSERT INTO shift_references(kind,organization_id,name,name_key)
                           VALUES('equipment',?,?,?)""", (org, name, name.lower()))
    register = FleetRegister(journal)
    one, two = register.machines("fleet")
    return register, one["id"], two["id"]


DAY = "2024-01-03"
BUY = dict(kind="purchase", day=DAY, party="Продавец", buyer="Владелец", price="124 000,55")
REVIEW = dict(kind="review", day="2024-01-07", pledge="no", leasing="no", ban="no",
              confirmed=True, note="Документы проверены")


def test_fleet_card_scope_revision_and_internal_name(fleet):
    store, mid, _ = fleet
    assert store.editable_organizations("fleet") == {"north": "north"}
    assert not store.editable_organizations("dispatcher")
    for token in ("driver", "dispatcher", "other", "expired", "reset"):
        with pytest.raises(PermissionError):
            store.save_machine(token, organization_id="north", name="Новый")
    with pytest.raises(PermissionError):
        store.journal.save_reference("fleet", "organization", "Компания", organization_id="north")
    with pytest.raises(ValueError):
        store.save_machine("other", organization_id="south", name="Подмена", record_id=mid, revision=1)
    with pytest.raises(ValueError):
        store.save_machine("fleet", organization_id="north", name="Модель", working_name="я"*81)
    fields = dict(organization_id="north", name="Тест", registration_number="123", fleet_number="07",
                  equipment_category="truck", licence_kind="road", licence_mark="C")
    official = store.save_machine("fleet", **fields, working_name="  Синий   новый  ")
    assert official == "Тест · гос. 123 · борт 07"
    row = next(r for r in store.machines("dispatcher") if r["name"] == official)
    assert row["working_name"] == "Синий новый"
    detail = store.detail("fleet", row["id"])
    fields.update(record_id=row["id"], revision=detail["revision"])
    store.journal.save_reference("admin", "equipment", **fields)
    assert store.detail("fleet", row["id"])["working_name"] == "Синий новый"
    with pytest.raises(ValueError, match="изменилась"):
        store.save_machine("fleet", **fields, working_name="Другой")
    fields["revision"] += 1
    assert store.save_machine("fleet", **fields, working_name="") == official
    detail = store.detail("fleet", row["id"])
    assert not detail["working_name"] and not detail["former_names"]


def test_rename_keeps_history_and_prevents_reuse(fleet):
    store, mid, _ = fleet
    store.record("fleet", mid, BUY)
    before = store.detail("fleet", mid)
    store.save_machine("fleet", organization_id="north", record_id=mid, revision=before["revision"],
                       name="Новая модель", registration_number="345")
    after = store.detail("fleet", mid)
    assert after["entries"] == before["entries"]
    assert [r["name"] for r in after["former_names"]] == [before["name"]]
    with pytest.raises(ValueError, match="уже использовалось"):
        store.save_machine("admin", organization_id="north", name=before["name"])
    assert store.detail("fleet", mid)["name"] == "Новая модель · гос. 345"


def test_private_specs_follow_card_and_latest_passport_without_duplicate_entry(fleet):
    store, mid, _ = fleet
    fields = dict(organization_id="north", record_id=mid, name="Машина")
    passport = store.record("fleet", mid, dict(kind="passport", day=DAY, party="Первый"))
    assert store.detail("fleet", mid)["passport_identifier"] == "Первый"
    store.record("fleet", mid, dict(kind="passport", day=DAY, party="Новый"), previous=passport)
    details = store.detail("fleet", mid)
    assert details["passport_identifier"] == "Новый" and details["specifications"] == {}
    custom = [dict(name="Тип кабины", value="Утеплённая", unit=""), dict(name="Давление", value="220", unit="бар")]
    store.save_machine("fleet", **fields, revision=details["revision"],
                       specifications=dict(length_mm="6 570", bucket_m3="1,250", maximum_kg=20000,
                                           unladen_kg="12 800", custom=custom))
    updated = store.detail("admin", mid)
    assert updated["specifications"] == dict(length_mm="6570", bucket_m3="1.25", maximum_kg="20000",
                                             unladen_kg="12800", custom=custom)
    assert updated["specifications_stamp"]["author"] == "fleet"
    assert "Утеплённая" not in str(store.machines("dispatcher"))
    assert "Утеплённая" not in str(store.journal.references("admin"))
    with pytest.raises(ValueError, match="изменилась"):
        store.save_machine("fleet", **fields, revision=details["revision"], specifications={})
    store.save_machine("admin", **fields, revision=updated["revision"], registration_number="123")
    renamed = store.detail("fleet", mid)
    assert renamed["specifications"] == updated["specifications"]
    store.save_machine("fleet", **fields, revision=renamed["revision"], specifications={})
    assert store.detail("admin", mid)["specifications"] == {}
    with store.journal._connection() as db:
        assert db.execute("SELECT COUNT(*) FROM fleet_specifications WHERE equipment_id=?", (mid,)).fetchone()[0] == 2


@pytest.mark.parametrize("specs", [
    {"unknown": "a"}, {"width_mm": -2}, {"height_mm": "5,5,0"}, {"bucket_m3": "inf"},
    {"year": "20200"}, {"power_kw": True}, {"unladen_kg": 100, "maximum_kg": 50},
    {"custom": [{"name": "Объем ковша", "value": "3"}]}, {"custom": [{"unit": "т"}]},
    {"custom": [{"name": " Рабочий   ход", "value": 20}, {"name": "рабочий ход", "value": 30}]},
])
def test_invalid_specs_do_not_rename_machine(fleet, specs):
    store, mid, _ = fleet
    before = store.detail("fleet", mid)
    with pytest.raises(ValueError):
        store.save_machine("fleet", organization_id="north", record_id=mid, revision=before["revision"],
                           name="Другая", specifications=specs)
    assert store.detail("fleet", mid) == before


def test_sale_review_requires_proof_and_recheck_after_transfer(fleet):
    register, mid, _ = fleet
    with pytest.raises(ValueError):
        register.record("fleet", mid, REVIEW)
    register.record("fleet", mid, BUY)
    register.record("admin", mid, dict(kind="register", day=DAY, party="Арендатор"))
    register.record("admin", mid, dict(REVIEW, confirmed=False, pledge="yes"))
    assert register.detail("fleet", mid)["sale_status"] == "Ограничения"
    register.record("fleet", mid, REVIEW)
    detail = register.detail("admin", mid)
    assert detail["owner"] == "Владелец" and detail["registered_to"] == "Арендатор"
    assert detail["sale_status"] == "Проверено" and not detail["reasons"]
    assert detail["entries"][-1]["kopecks"] == 12400055
    register.record("fleet", mid, dict(kind="transfer", day="2024-01-08", party="Новое лицо"))
    assert register.detail("fleet", mid)["sale_status"] == "Проверить"
    register.record("fleet", mid, dict(kind="remove", day="2024-01-09"))
    register.record("fleet", mid, dict(BUY, kind="sale", day="2024-01-10", buyer="Следующий"))
    result = register.detail("fleet", mid)
    assert result["sale_status"] == "Продана" and result["registration"] == "Снята с учёта"
    assert not result["registered_to"] and not result["archived"]


@pytest.mark.parametrize("data", [
    dict(BUY, price="NaN"), dict(BUY, price="1.234"), dict(BUY, price=-3), dict(BUY, buyer=""),
    dict(REVIEW, ban="yes"), dict(REVIEW, pledge="unknown"), dict(REVIEW, note=""),
    dict(kind="inspection", day=DAY, due="2024-01-01"), dict(kind="transfer", day=DAY),
])
def test_invalid_records_are_atomic(fleet, data):
    register, mid, _ = fleet
    with pytest.raises(ValueError):
        register.record("fleet", mid, data)
    assert register.detail("admin", mid)["entries"] == []


def test_only_public_columns_and_fresh_authorization_on_each_read(fleet):
    register, mid, other = fleet
    key = register.record("fleet", mid, dict(BUY, note="Частное"))
    register.record("fleet", mid, dict(kind="inspection", day=DAY, due=DAY, party="Частное"))
    register.record("fleet", mid, dict(kind="osago", day=DAY, due=str(date.today() + timedelta(days=30))))
    register.record("fleet", mid, dict(kind="osago", day="2023-01-01", due=DAY))
    scan = b"%PDF-1.6\nprivate"
    assert register.attach("fleet", mid, key, "../doc.pdf", scan)
    assert not register.attach("fleet", mid, key, "copy.pdf", scan)
    assert register.download("admin", mid, 1) == ("doc.pdf", scan)
    public = register.machines("dispatcher")[0]
    assert public["overdue"] and public["soon"]
    assert not {"owner", "registered_to", "sale_status", "entries", "scans", "reasons"}.intersection(public)
    assert "Частное" not in str(public)
    for token in ("driver", "user", "other", "dispatcher", "reset", "expired"):
        for method, args in [(register.detail, (mid,)), (register.record, (mid, BUY)),
                             (register.attach, (mid, key, "x.pdf", scan)), (register.download, (mid, 1))]:
            with pytest.raises(PermissionError):
                method(token, *args)
    assert not register.machines("driver")
    assert {m["id"] for m in register.machines("other")}.isdisjoint({mid, other})
    with pytest.raises(ValueError):
        register.attach("fleet", other, key, "wrong.pdf", scan)
    with pytest.raises(PermissionError):
        register.download("fleet", other, 1)
    with pytest.raises(ValueError):
        register.attach("fleet", mid, key, "wrong.jpg", scan)


def test_corrections_keep_previous_scans_and_reject_stale_edits(fleet):
    register, mid, other = fleet
    key = register.record("admin", mid, BUY)
    register.attach("fleet", mid, key, "contract.pdf", b"%PDF-contract")
    register.record("fleet", mid, dict(BUY, price="45"), previous=key)
    for target in (other, mid):
        with pytest.raises(ValueError):
            register.record("admin", target, BUY, previous=key)
    detail = register.detail("fleet", mid)
    assert detail["entries"][0]["kopecks"] == 4500
    assert detail["corrections"][0]["kopecks"] == 12400055
    assert detail["scans"][0]["entry_id"] == key
    assert register.download("fleet", mid, 1)[1] == b"%PDF-contract"


@pytest.mark.parametrize("kind", ["inspection", "osago", "kasko"])
def test_fleet_can_correct_only_expiry_when_import_had_no_start(fleet, kind):
    register, mid, _ = fleet
    with register.journal._connection() as db:
        old = db.execute("""INSERT INTO fleet_entries(equipment_id,kind,day,due,author,created_at,note)
                          VALUES(?,?,'','2026-02-01','import','2026-01-01','')""", (mid, kind)).lastrowid
    change = dict(kind=kind, day="", due="2026-02-15")
    with pytest.raises(PermissionError):
        register.record("dispatcher", mid, change, previous=old)
    with pytest.raises(ValueError):
        register.record("fleet", mid, change)
    with pytest.raises(ValueError):
        register.record("fleet", mid, dict(change, due=""), previous=old)
    corrected = register.record("fleet", mid, change, previous=old)
    detail = register.detail("fleet", mid)
    assert detail[kind] == "2026-02-15" and detail[kind + "_date"] == ""
    assert detail["corrections"][0]["id"] == old
    assert detail["entries"][0]["author"] == "fleet"
    with pytest.raises(ValueError):
        register.record("fleet", mid, change, previous=old)
    dated = register.record("fleet", mid, dict(change, day=DAY), previous=corrected)
    with pytest.raises(ValueError):
        register.record("fleet", mid, change, previous=dated)
