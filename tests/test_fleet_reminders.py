from datetime import date, timedelta

import pytest

from rag_catalog.cli import fleet_reminders as reminders
from rag_catalog.core.fleet import FleetRegister
from rag_catalog.core.user_auth_db import UserAuthDB
from rag_catalog.core.work_shifts import WorkShiftJournal


TODAY = date(2026, 1, 1)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    cfg = {"users_db_path": str(tmp_path / "users.db"), "work_shifts_db_path": str(tmp_path / "work_shifts.db"),
           "employee_office_url": "https://office.example.org"}
    auth = UserAuthDB(cfg["users_db_path"])
    with auth._connect() as db:
        db.execute("""INSERT INTO users(id,username,created_at,status,telegram_chat_id,telegram_linked_at)
                       VALUES(10,'manager','2024','active','123','2024')""")
        db.execute("""UPDATE employee_memberships SET roles_json='["fleet"]'
                       WHERE username='manager' AND organization_id='default'""")
        db.execute("INSERT INTO max_bindings(user_id,max_user_id,linked_at) VALUES(10,'456','2024')")
    journal = WorkShiftJournal(cfg["work_shifts_db_path"], auth)
    register = FleetRegister(journal)
    with journal._connection() as db:
        for i in range(1, 8):
            db.execute("""INSERT INTO shift_references(id,kind,organization_id,name,name_key,archived)
                          VALUES(?,'equipment',?,?,?,?)""",
                       (i, "other" if i == 7 else "default", f"Машина {i}", str(i), int(i == 6)))
    monkeypatch.setattr(register, "_actor", lambda token: {"username": "admin", "is_platform_admin": True})
    notices = []
    monkeypatch.setattr(reminders, "dispatch_notice", lambda cfg, item: notices.append(item) or True)

    def deadline(mid=1, kind="inspection", days=30, previous=None):
        return register.record("t", mid, dict(kind=kind, day="2024-01-01", note="закрытые сведения",
                                             due=str(TODAY + timedelta(days=days))), previous=previous)

    def run(days=0, send=True):
        return reminders.run(cfg, "manager", send=send, today=TODAY + timedelta(days=days))

    return auth, register, deadline, run, notices


def test_stages_per_channel_and_batched_catchup(setup, tmp_path):
    _, _, deadline, run, notices = setup
    for kind in ("osago", "inspection", "kasko"):
        deadline(kind=kind)
    assert run(-1)["deadlines"] == 0
    assert run(send=False)["pending"] == {"max": 3, "telegram": 3}
    assert not notices and not (tmp_path / "fleet_reminders.db").exists()
    for day, wording in [(0, "через 30 дн."), (24, "через 6 дн."), (29, "завтра"),
                         (30, "сегодня"), (31, "срок прошёл")]:
        assert run(day)["delivered"] == {"max": 3, "telegram": 3}
        run(day)
        assert len(notices) == 2
        assert {(n["provider"], n["sender_id"]) for n in notices} == {("telegram", "123"), ("max", "456")}
        for n in notices:
            assert all(t in n["text"] for t in (wording, "Машина 1", "Техосмотр", "ОСАГО", "КАСКО",
                                                 "31.01.2026", "https://office.example.org/fleet"))
            assert "закрытые" not in n["text"]
        notices.clear()
    run(60)
    assert not notices


def test_corrections_new_policy_and_exclusions(setup):
    _, register, deadline, run, notices = setup
    old = deadline()
    original = {i: deadline(i) for i in range(2, 8)}
    register.record("t", 2, dict(kind="remove", day="2025-01-01"))
    register.record("t", 3, dict(kind="sale", day="2025-01-01", party="A", buyer="B", price="10"))
    register.record("t", 4, dict(kind="inspection", day="2025-01-01", due="2027-01-01"))
    deadline(5, days=90, previous=original[5])
    assert run()["deadlines"] == 1
    assert all("Машина 1:" in n["text"] for n in notices)
    deadline(days=30, previous=old)
    assert run()["pending"]["max"] == 0
    register.record("t", 1, dict(kind="inspection", day="2025-02-01", due="2026-02-15"))
    assert run()["deadlines"] == 0
    assert run(15)["delivered"]["max"] == 1


@pytest.mark.parametrize("sql", [
    "UPDATE users SET status='blocked'",
    "UPDATE users SET must_change_password=1",
    """UPDATE employee_memberships SET roles_json='["dispatcher","admin"]'""",
    "DELETE FROM employee_memberships",
])
def test_no_delivery_without_active_fleet_role(setup, sql):
    auth, _, deadline, run, notices = setup
    deadline()
    with auth._connect() as db:
        db.execute(sql)
    assert not run()["authorized"] and not notices


def test_private_links_only_and_independent_retry(setup, monkeypatch):
    auth, _, deadline, run, notices = setup
    deadline(days=-90)
    with auth._connect() as db:
        db.execute("UPDATE users SET telegram_chat_id='-123'")
        db.execute("DELETE FROM max_bindings")
    assert not run()["channels"] and not notices
    with auth._connect() as db:
        db.execute("UPDATE users SET telegram_chat_id='123'")
        db.execute("INSERT INTO max_bindings VALUES(10,'456','2024')")
    with monkeypatch.context() as ctx:
        ctx.setattr(reminders, "dispatch_notice", lambda cfg, item: item["provider"] == "max")
        assert run()["failed"] == ["telegram"]
    run()
    assert [n["provider"] for n in notices] == ["telegram"]


def test_unlink_before_second_channel(setup, monkeypatch):
    auth, _, deadline, run, notices = setup
    deadline()

    def deliver(cfg, item):
        notices.append(item)
        with auth._connect() as db:
            db.execute("DELETE FROM max_bindings")
        return True

    monkeypatch.setattr(reminders, "dispatch_notice", deliver)
    run()
    assert [n["provider"] for n in notices] == ["telegram"]


def test_large_digest_only_retries_failed_batch(setup, monkeypatch):
    _, register, deadline, run, notices = setup
    with register.journal._connection() as db:
        for i in range(10, 52):
            name = f"Экскаватор №{i} " + "А" * 140
            db.execute("""INSERT INTO shift_references(id,kind,organization_id,name,name_key)
                          VALUES(?,'equipment','default',?,?)""", (i, name, name.casefold()))
    for i in range(10, 52):
        deadline(i)

    def fail_second(cfg, item):
        if len(notices) == 1 and item["provider"] == "telegram":
            return False
        notices.append(item)
        return True

    with monkeypatch.context() as ctx:
        ctx.setattr(reminders, "dispatch_notice", fail_second)
        assert run()["failed"] == ["telegram"]
    run()
    for channel in ("telegram", "max"):
        texts = [n["text"] for n in notices if n["provider"] == channel]
        assert len(texts) > 1 and all(len(t.encode("utf-16-le")) <= 6000 for t in texts)
        assert all("".join(texts).count(f"№{i} ") == 1 for i in range(10, 52))
