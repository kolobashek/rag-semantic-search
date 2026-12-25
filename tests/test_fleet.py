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
