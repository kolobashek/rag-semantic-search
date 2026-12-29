from concurrent.futures import ThreadPoolExecutor

import pytest
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts
from test_shift_roles import data

from rag_catalog.core.salary_timesheet import SalaryTimesheet

SCOPE = "default"
DAY = "2026-10-07"


@pytest.fixture
def grid(payroll):
    journal, pay, t = payroll
    for label in ("Завод", "Склад"):
        journal.save_reference(t["dispatch"], "organization", label)
    employers = {v: k for k, v in pay.employment_options(t["cloud"], SCOPE)["employers"].items()}
    pay.set_pay_method(t["cloud"], SCOPE, "2026-10", "driver", "salary", 88000,
                       employment=dict(employer_id=employers["Завод"], hired_on="2026-10-02"))
    return SalaryTimesheet(journal), (t["cloud"], SCOPE, DAY), employers


def _item(sheet, day=DAY, minutes=480, employee="driver"):
    cell = next(r for r in sheet["rows"] if r["employee"] == employee)["cells"][day]
    return dict(employee=employee, day=day, minutes=minutes,
                **{k: cell[k] for k in ("id", "revision", "employer_id")})


def test_draft_edit_clear_approval_and_audit(payroll, grid):
    journal, pay, tokens = payroll
    service, args, _ = grid
    pay.set_norm(*args[:2], "2026-10", [480] * 22 + [0] * 9, revision=None)
    sheet = service.read(*args)
    assert len(sheet["days"]) == 31
    assert [r["employee"] for r in sheet["rows"]] == ["driver"]
    assert service.save(*args, "month", [_item(sheet), _item(sheet, "2026-10-08", 1440)]) == 2
    first = service.read(*args, "week")
    draft = _item(first, minutes=450)
    assert draft["id"] and draft["revision"] == 1
    service.save(*args, "week", [draft, _item(first, "2026-10-08", 0)])
    edited = service.read(*args)
    assert edited["rows"][0]["cells"]["2026-10-08"]["status"] == "empty"
    assert _item(edited)["id"] == draft["id"]
    p = pay.sheet(*args[:2], "2026-10")["people"]["driver"]
    assert (p["pending"], p["minutes"], p["estimate"]) == (450, 0, 0)
    with pytest.raises(ValueError, match="изменились"):
        service.save(*args, "month", [draft], approve=True)
    service.save(*args, "month", [_item(edited, minutes=450)], approve=True)
    approved = service.read(*args)["rows"][0]["cells"][DAY]
    assert approved["locked"] and approved["approved_minutes"] == 450
    with pytest.raises(ValueError):
        service.save(*args, "month", [dict(draft, minutes=0)])
    p = pay.sheet(*args[:2], "2026-10")["people"]["driver"]
    assert (p["pending"], p["minutes"], p["estimate"]) == (0, 450, 375000)
    history = journal.history(tokens["dispatch"], draft["id"])
    assert [r["action"] for r in history] == ["create", "edit", "approved"]
    assert all(r["actor"] == "cloud" for r in history)
    totals = journal.month_sheet(tokens["dispatch"], "2026-10", attendance_only=True)
    assert totals["driver"]["approved"] == 450


def test_cross_month_salary_and_employment_coverage(payroll, grid):
    _, pay, _ = payroll
    service, args, employers = grid
    old, = pay.employment_options(*args[:2])["periods"]["driver"]
    pay.save_employment(*args[:2], "driver", dict(period_id=old["id"], revision=old["revision"],
                        employer_id=employers["Завод"], hired_on="2026-10-02", dismissed_on="2026-10-06"))
    pay.save_employment(*args[:2], "driver", dict(employer_id=employers["Склад"], hired_on="2026-10-08"))
    pay.set_salary(*args[:2], "2027-01", "driver", 0)
    row, = service.read(*args)["rows"]
    assert row["employer_names"] == ["Завод", "Склад"]
    for day in ("2026-10-01", DAY):
        assert row["cells"][day]["locked"]
    assert row["cells"]["2026-10-06"]["employer_id"] == employers["Завод"]
    assert row["cells"]["2026-10-08"]["employer_id"] == employers["Склад"]
    week = service.read(*args[:2], "2027-01-03", "week")
    assert (week["days"][0], week["days"][-1]) == ("2026-12-28", "2027-01-03")
    assert not week["rows"][0]["cells"]["2026-12-31"]["locked"]
    assert week["rows"][0]["cells"]["2027-01-01"]["locked"]
    assert not service.read(*args[:2], "2027-01-01")["rows"]
    with pytest.raises(ValueError, match="оклад"):
        service.save(*args[:2], "2027-01-03", "week", [_item(week, "2027-01-01")])


def test_unassigned_staff_and_concurrent_employers_require_choice(payroll, grid):
    journal, pay, tokens = payroll
    service, args, employers = grid
    person = journal.save_employee(tokens["dispatch"], offline=True, create=True, display_name="Петров Тест",
                                   hire_date="2026-10-04")
    pay.set_salary(*args[:2], "2026-10", person, 30000)
    pay.save_employment(*args[:2], "driver", dict(employer_id=employers["Склад"], hired_on="2026-10-03"))
    sheet = service.read(*args)
    assert sheet["needs_choice"] and all(r["cells"][DAY]["locked"] for r in sheet["rows"])
    choice = employers["Склад"]
    explicit = service.read(*args, employer_id=choice)
    assert all(r["cells"][DAY]["employer_id"] == choice for r in explicit["rows"])
    with pytest.raises(ValueError, match="периода"):
        service.save(*args, "month", [_item(explicit, "2026-10-02", employee=person)], employer_id=choice)
    service.save(*args, "month", [_item(explicit, employee=k) for k in (person, "driver")], employer_id=choice)
    assert person not in pay.employment_options(*args[:2])["periods"]
    reopened = service.read(*args)
    assert not any(r["cells"][DAY]["locked"] for r in reopened["rows"])
    service.save(*args, "month", [_item(reopened, employee=person)], approve=True)
    assert [r["cells"][DAY]["status"] for r in reopened["rows"]] == ["draft", "draft"]
    assert sorted(r["cells"][DAY]["status"] for r in service.read(*args)["rows"]) == ["approved", "draft"]


def test_existing_shifts_are_counted_once_and_never_edited(payroll, grid):
    journal, _, tokens = payroll
    service, args, _ = grid
    stale = _item(service.read(*args))
    journal.save(tokens["dispatch"], dict(data(employee="driver"), organization="Завод"))
    with pytest.raises(ValueError, match="диспетчерской"):
        service.save(*args, "month", [stale])
    manual = journal.save(tokens["dispatch"], dict(employee="driver", work_date=DAY, shift_number=2,
                                                  organization="Завод", hours=2, entry_type="attendance"))
    journal.transition(tokens["dispatch"], manual["id"], manual["revision"], "approved")
    sheet = service.read(*args)
    cell = sheet["rows"][0]["cells"][DAY]
    assert (cell["minutes"], cell["approved_minutes"], cell["status"]) == (600, 120, "mixed")
    assert cell["locked"]
    with pytest.raises(ValueError):
        service.save(*args, "month", [_item(sheet)], approve=True)


def test_validation_scope_and_atomic_batch(payroll, grid):
    _, _, tokens = payroll
    service, args, _ = grid
    sheet = service.read(*args)
    good = _item(sheet)
    for role in ("driver", "dispatch"):
        with pytest.raises(PermissionError):
            service.read(tokens[role], *args[1:])
        with pytest.raises(PermissionError):
            service.save(tokens[role], *args[1:], "month", [good])
    with pytest.raises(PermissionError):
        service.read(args[0], "other", DAY)
    with pytest.raises(ValueError):
        service.read(*args, employer_id=-1)
    for patch in ({"minutes": True}, {"minutes": 1441}, {"minutes": -1}, {"minutes": 0}, {"minutes": 0.1},
                  {"day": "2026-11-07"}, {"day": DAY}, {"day": "2026-10-01"}, {"employee": "cloud"},
                  {"employer_id": -1}, {"id": 8, "revision": 1}):
        with pytest.raises(ValueError):
            service.save(*args, "month", [good, dict(_item(sheet, "2026-10-08"), **patch)], approve=True)
    assert service.read(*args) == sheet


def test_two_writers_for_same_day_cannot_double_pay(payroll, grid):
    service, args, _ = grid
    item = _item(service.read(*args))

    def save():
        try:
            return service.save(*args, "month", [item], approve=True)
        except ValueError:
            return 0

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [pool.submit(save) for _ in range(2)]
    assert sum(f.result() for f in results) == 1
    assert service.read(*args)["rows"][0]["cells"][DAY]["approved_minutes"] == 480
