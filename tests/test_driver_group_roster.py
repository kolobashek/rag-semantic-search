"""Driver group suggestions, permissions and all-or-nothing assignments."""

from datetime import date, timedelta

import pytest
from test_shift_roles import accounts as accounts

from rag_catalog.core.shift_payroll import MonthlyPayroll, payment_days, save_day
from rag_catalog.core.work_shifts import WorkShiftJournal

ORG = "default"
DAY = "2026-03-01"


@pytest.fixture
def desk(accounts, tmp_path):
    auth, tokens = accounts
    assert auth.create_employee_organization(admin_username="admin", name="Другой журнал", organization_id="other")["ok"]
    return WorkShiftJournal(tmp_path / "shifts.db", auth), tokens


def _roster(journal, token, day=DAY):
    return {r["employee"]: r for r in journal.driver_group_roster(token, ORG, day)}


def test_categories_only_suggest_jobs_and_do_not_create_assignments(desk):
    journal, tokens = desk
    actor = tokens["dispatch"]
    journal.set_categories(actor, ORG, "driver", ["loader", "office"])
    journal.set_categories(actor, ORG, "both", ["truck"])
    multi = journal.save_employee(actor, offline=True, create=True, display_name="Два допуска",
                                  categories=["excavator", "car"])
    mechanic = journal.save_employee(actor, offline=True, create=True, display_name="Слесарь", categories=["mechanic"])
    roster = _roster(journal, actor)
    assert (roster["driver"]["suggestion"], roster["driver"]["review"]) == ("default:loader", False)
    assert (roster["both"]["suggestion"], roster["both"]["review"]) == ("default:truck", True)
    assert (roster[multi]["suggestion"], roster[multi]["review"]) == ("", True)
    assert roster[mechanic]["suggestion"] == ""
    assert all(not row["driver_group"] and not row["since"] for row in roster.values())
    with journal._connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM shift_driver_assignments").fetchone()[0] == 0


def test_imported_roles_take_priority_but_mismatches_require_review(desk):
    journal, tokens = desk
    actor = tokens["dispatch"]
    journal.set_categories(actor, ORG, "driver", ["car"])
    journal.set_categories(actor, ORG, "both", ["dozer"])
    with journal._connection() as conn:
        conn.executemany("""INSERT INTO shift_driver_suggestions (org,employee,group_id,source,review)
                            VALUES (?,?,?,?,?)""", [
            (ORG, "driver", "default:grader", "Должность", 0),
            (ORG, "both", "default:dozer", "Проверка", 1),
            ("other", "driver", "other:loader", "Чужой журнал", 0),
        ])
    before = _roster(journal, actor)
    assert (before["driver"]["suggestion"], before["driver"]["source"]) == ("default:grader", "Должность")
    assert before["driver"]["review"] and before["both"]["review"]
    assert before["both"]["suggestion"] == "default:dozer"
    journal.set_driver_group(actor, ORG, "driver", "default:excavator", "2026-03-02")
    assert _roster(journal, actor)["driver"] == before["driver"]
    current = _roster(journal, actor, "2026-03-02")["driver"]
    assert (current["driver_group"], current["since"]) == ("default:excavator", "2026-03-02")
    assert not current["suggestion"] and not current["review"] and not current["source"]
    assert journal.qualifications(actor, ORG)["driver"] == ["car"]


def test_bulk_assignment_rolls_back_earlier_rows_on_any_invalid_member(desk):
    journal, tokens = desk
    actor = tokens["dispatch"]
    outsider = journal.save_employee(tokens["admin"], organization_id="other", offline=True,
                                     create=True, display_name="Другой журнал")
    journal.set_driver_group(actor, ORG, "both", "default:truck", DAY)
    first = ("driver", "default:loader", "")
    for rejected in (("both", "default:grader", ""), (outsider, "default:car", ""),
                     ("both", "other:car", "default:truck"), first):
        with pytest.raises(ValueError):
            journal.set_driver_groups(actor, ORG, DAY, [first, rejected])
        rows = _roster(journal, actor)
        assert outsider not in rows
        assert rows["driver"]["driver_group"] == ""
        assert rows["both"]["driver_group"] == "default:truck"
    assert journal.set_driver_groups(actor, ORG, DAY, [first, ("both", "", "default:truck")]) == 2
    rows = _roster(journal, actor)
    assert rows["driver"]["driver_group"] == "default:loader"
    assert rows["both"]["driver_group"] == ""


def test_groups_respect_journal_and_payroll_permissions(desk):
    journal, tokens = desk
    for token, scope in ((tokens["driver"], ORG), (tokens["cloud"], ORG), (tokens["dispatch"], "other")):
        with pytest.raises(PermissionError):
            journal.driver_groups(token, scope)
        with pytest.raises(PermissionError):
            journal.driver_group_roster(token, scope, DAY)
        with pytest.raises(PermissionError):
            journal.save_driver_group(token, scope, "Новая группа")
        with pytest.raises(PermissionError):
            journal.set_driver_groups(token, scope, DAY, [("driver", f"{scope}:car", "")])
    journal.auth.set_payroll_owner("cloud")
    payroll = tokens["cloud"]
    MonthlyPayroll(journal).save_name(payroll, ORG, "driver", "ФИО для квитка", revision=None)
    assert _roster(journal, payroll)["driver"]["name"] == "ФИО для квитка"
    assert _roster(journal, tokens["dispatch"])["driver"]["name"] != "ФИО для квитка"
    group = journal.save_driver_group(payroll, ORG, "Водители автобусов")
    journal.set_driver_group(payroll, ORG, "driver", group, DAY)
    assert _roster(journal, tokens["dispatch"])["driver"]["driver_group"] == group
    assert group not in {g["id"] for g in journal.driver_groups(payroll, "other")}


def test_office_job_for_login_and_offline_staff_does_not_change_access(desk):
    journal, tokens = desk
    dispatch = tokens["dispatch"]
    journal.auth.set_payroll_owner("dispatch")
    clerk = journal.save_employee(dispatch, offline=True, create=True, display_name="Сотрудник офиса")
    terms = dict(since=DAY, pay_day=25, per_shift=False, shift_cents=None)
    position = journal.save_driver_group(dispatch, ORG, "Бухгалтер", terms=terms)
    assert not _roster(journal, dispatch)["cloud"]["driver_group"]
    assert journal.set_driver_groups(dispatch, ORG, DAY, [("cloud", position, ""), (clerk, position, "")]) == 2
    assert not _roster(journal, dispatch, "2026-02-28")["cloud"]["driver_group"]
    assert _roster(journal, dispatch)["cloud"]["driver_group"] == position
    journal.save_driver_group(dispatch, ORG, "Старший бухгалтер", group_id=position, revision=1)
    job = next(item for item in journal.driver_groups(dispatch, ORG) if item["id"] == position)
    assert job["title"] == job["name"] == "Старший бухгалтер"
    with journal._connection() as conn:
        assert payment_days(conn, ORG, on=DAY)["cloud"] == 25
        save_day(conn, journal.auth.get_user_by_session(dispatch), ORG, "cloud", 15, 0)
        days = payment_days(conn, ORG, on=DAY)
        assert (days["cloud"], days[clerk]) == (15, 25)
    with pytest.raises(PermissionError):
        journal.driver_groups(tokens["cloud"], ORG)


def test_archive_blocks_active_and_future_members_and_keeps_history(desk):
    journal, tokens = desk
    actor = tokens["dispatch"]
    name = "Водители автобусов"
    group = journal.save_driver_group(actor, ORG, name)
    for invalid in (" водители   АВТОБУСОВ  ", " Без группы ", " Без должности ", "Все должности", "Водитель автогрейдера"):
        with pytest.raises(ValueError):
            journal.save_driver_group(actor, ORG, invalid)
    yesterday, today, tomorrow = [(date.today() + timedelta(days=n)).isoformat() for n in (-1, 0, 1)]
    journal.set_driver_group(actor, ORG, "driver", group, yesterday)
    with pytest.raises(ValueError):
        journal.save_driver_group(actor, ORG, name, group_id=group, revision=1, archived=True)
    journal.set_driver_group(actor, ORG, "driver", "", today, previous=group)
    journal.set_driver_group(actor, ORG, "both", group, tomorrow)
    with pytest.raises(ValueError):
        journal.save_driver_group(actor, ORG, name, group_id=group, revision=1, archived=True)
    journal.set_driver_group(actor, ORG, "both", "", tomorrow, previous=group)
    journal.save_driver_group(actor, ORG, name, group_id=group, revision=1, archived=True)
    with journal._connection() as conn:
        conn.execute("""INSERT INTO shift_driver_suggestions(org,employee,group_id,source,review)
                        VALUES(?,?,?,?,0)""", (ORG, "driver", group, "Должность"))
    assert _roster(journal, actor, yesterday)["driver"]["driver_group"] == group
    driver = _roster(journal, actor, today)["driver"]
    assert not driver["suggestion"] and driver["review"]
    with pytest.raises(ValueError):
        journal.set_driver_group(actor, ORG, "driver", group, today)
    with pytest.raises(ValueError):
        journal.save_driver_group(actor, ORG, name, group_id=group, revision=1)
    journal.save_driver_group(actor, ORG, name, group_id=group, revision=2)
    assert _roster(journal, actor, today)["driver"]["suggestion"] == group
