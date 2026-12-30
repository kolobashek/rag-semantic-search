"""Attendance-only payroll entries share the shift journal and its approval history."""

from concurrent.futures import ThreadPoolExecutor

import pytest
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts
from test_shift_roles import data

from rag_catalog.core.exit_timesheet import ExitTimesheet
from rag_catalog.core.salary_timesheet import SalaryTimesheet

MONTH = "2026-10"
DAY = "2026-10-07"
NEXT = "2026-10-08"
MECHANIC = "default:driver_mechanic"


@pytest.fixture
def grid(payroll):
    journal, pay, tokens = payroll
    args = tokens["cloud"], "default", MONTH
    employer = pay.create_employer(*args[:2], "Завод")["id"]
    pay.save_employment(*args[:2], "driver", dict(employer_id=employer, hired_on="2026-10-02"))
    pay.set_pay_method(*args, "driver", "shift", "2050.50")
    return ExitTimesheet(journal), args, employer


def _cell(sheet, day=DAY, employee="driver"):
    return next(row for row in sheet["rows"] if row["employee"] == employee)["cells"][day]


def _mark(sheet, day=DAY, *, employee="driver", marked=True):
    cell = _cell(sheet, day, employee)
    return dict(employee=employee, day=day, marked=marked,
                **{k: cell[k] for k in ("id", "revision", "employer_id")})


def test_draft_clear_approve_and_recalculate_without_hours(payroll, grid):
    journal, pay, tokens = payroll
    service, args, employer = grid
    sheet = service.read(*args)
    assert len(sheet["days"]) == 31 and [r["employee"] for r in sheet["rows"]] == ["driver"]
    assert _cell(sheet)["employer_id"] == employer and not _cell(sheet)["unpriced"]
    assert service.save(*args, 1, [_mark(sheet), _mark(sheet, NEXT)]) == 2
    drafts = service.read(*args)
    first = _mark(drafts)
    assert _cell(drafts)["marked"] and not _cell(drafts)["locked"]
    assert _cell(drafts)["status"] == "draft" and first["id"] and first["revision"] == 1
    person = pay.sheet(*args)["people"]["driver"]
    assert (person["pending_exits"], person["exits"], person["estimate"]) == (2, 0, 0)
    service.save(*args, 1, [_mark(drafts, NEXT, marked=False)])
    assert _cell(service.read(*args), NEXT)["status"] == "empty"
    with pytest.raises(ValueError):
        service.save(*args, 1, [_mark(drafts, NEXT)], approve=True)
    service.save(*args, 1, [first], approve=True)
    approved = _cell(service.read(*args))
    assert approved["marked"] and approved["locked"] and approved["status"] == "approved"
    with pytest.raises(ValueError):
        service.save(*args, 1, [dict(first, marked=False)])
    row = journal.get(tokens["dispatch"], first["id"])
    assert row["exit_only"] and row["entry_type"] == "attendance" and row["organization"] == "Завод"
    assert not any(row[k] for k in ("work_minutes", "repair_minutes", "equipment", "waybill_number"))
    history = journal.history(tokens["dispatch"], first["id"])
    assert [entry["action"] for entry in history] == ["create", "approved"]
    assert all(entry["actor"] == "cloud" for entry in history)
    assert journal.month_sheet(tokens["dispatch"], MONTH)["driver"]["exits"] == [(7, 1, True)]
    person = pay.sheet(*args)["people"]["driver"]
    assert (person["pending_exits"], person["exits"], person["minutes"], person["estimate"]) == (0, 1, 0, 205050)


@pytest.mark.parametrize("vehicle", [True, False])
def test_journal_entries_block_duplicate_but_allow_other_shift_numbers(payroll, grid, vehicle):
    journal, pay, tokens = payroll
    service, args, _ = grid
    stale = _mark(service.read(*args))
    payload = dict(data(employee="driver"), organization="Завод")
    dispatch = tokens["dispatch"]
    if vehicle:
        payload["equipment"] = journal.save_reference(dispatch, "equipment", "Truck", equipment_category="truck",
                                                      licence_kind="road", licence_mark="C")
        journal.set_categories(dispatch, "default", "driver", ["truck"], licences={
            "road": dict(marks=["C"], since="2026-01-01", until="2030-01-01")})
    else:
        payload.update(entry_type="attendance", equipment="", hours=0, exit_only=True)
    row = journal.save(dispatch, payload)
    cell = _cell(service.read(*args))
    assert cell["locked"] and cell["status"] == "draft" and cell["reason"]
    for item in (stale, dict(stale, id=row["id"], revision=row["revision"], marked=False)):
        with pytest.raises(ValueError):
            service.save(*args, 1, [item], approve=True)
    journal.transition(dispatch, row["id"], row["revision"], "approved")
    second = service.read(*args, 2)
    assert not _cell(second)["locked"] and _cell(second)["other_shifts"] == [1]
    service.save(*args, 2, [_mark(second)], approve=True)
    assert _cell(service.read(*args))["other_shifts"] == [2]
    person = pay.sheet(*args)["people"]["driver"]
    assert (person["exits"], person["estimate"]) == (2, 410100)


def test_dated_job_unpriced_exit_and_factual_employer_without_hiring(payroll, grid):
    journal, pay, _ = payroll
    service, args, employer = grid
    journal.set_driver_group(*args[:2], "both", MECHANIC, DAY)
    sheet = service.read(*args)
    assert sheet["needs_choice"] and _cell(sheet, employee="both")["locked"]
    chosen = service.read(*args, 3, employer_id=employer)
    assert _cell(chosen, "2026-10-06", "both")["locked"]
    assert _cell(chosen, DAY, "both")["unpriced"] and not _cell(chosen, DAY, "both")["locked"]
    service.save(*args, 3, [_mark(chosen, employee="both")], approve=True, employer_id=employer)
    assert "both" not in pay.employment_options(*args[:2])["periods"]
    person = pay.sheet(*args)["people"]["both"]
    assert person["unpriced_exits"] == 1 and person["estimate"] is None
    journal.save_driver_group(*args[:2], "Водитель-слесарь", group_id=MECHANIC, revision=0,
                              terms=dict(since=DAY, pay_day=25, per_shift=True, shift_cents=197500))
    assert not _cell(service.read(*args, 3), DAY, "both")["unpriced"]
    assert pay.sheet(*args)["people"]["both"]["estimate"] == 197500


def test_recheck_pay_method_and_separate_salary_drafts(payroll, grid):
    journal, pay, _ = payroll
    service, args, _ = grid
    service.save(*args, 1, [_mark(service.read(*args))])
    draft = _mark(service.read(*args))
    pay.set_pay_method(*args, "driver", "salary", 50000)
    with pytest.raises(ValueError):
        service.save(*args, 1, [draft], approve=True)
    hours = SalaryTimesheet(journal)
    assert _cell(hours.read(*args[:2], DAY))["locked"]
    pay.set_pay_method(*args, "driver", "shift", 2000)
    assert _cell(service.read(*args))["status"] == "draft"


def test_site_specific_rate_cannot_be_used_for_blank_attendance(payroll, grid):
    journal, pay, tokens = payroll
    service, args, employer = grid
    journal.save_reference(tokens["dispatch"], "workplace", "Карьер")
    rate = dict(code="work", unit="shift", target="pay", since=DAY, price=3500)
    pay.save_time_rate(*args[:2], workplace="Карьер", **rate)
    assert "both" not in {r["employee"] for r in service.read(*args)["rows"]}
    pay.save_time_rate(*args[:2], **dict(rate, price=1800))
    sheet = service.read(*args, employer_id=employer)
    assert _cell(sheet, "2026-10-06", "both")["locked"]
    service.save(*args, 1, [_mark(sheet, employee="both")], approve=True, employer_id=employer)
    assert pay.sheet(*args)["people"]["both"]["estimate"] == 180000


def test_two_waybills_show_one_approved_exit_and_warn_only_on_confirmed_conflict(payroll):
    journal, pay, tokens = payroll
    args = tokens["cloud"], "default", MONTH
    dispatch = tokens["dispatch"]
    service = ExitTimesheet(journal)
    journal.save_reference(dispatch, "workplace", "Карьер")
    rate = dict(code="work", unit="shift", target="pay", since=DAY, price=3500)
    pay.save_time_rate(*args[:2], workplace="Карьер", **rate)
    pay.save_time_rate(*args[:2], **dict(rate, price=1800))
    first = journal.save(dispatch, data(employee="driver"))
    journal.transition(dispatch, first["id"], first["revision"], "approved")
    extra = journal.save(dispatch, dict(data(employee="driver"), equipment="Самосвал", workplace="Карьер"))
    cell = _cell(service.read(*args))
    assert cell["locked"] and cell["marked"] and cell["status"] == "approved" and not cell["unpriced"]
    journal.transition(dispatch, extra["id"], extra["revision"], "approved")
    cell = _cell(service.read(*args))
    assert cell["marked"] and cell["unpriced"] and "Часы и рейсы" in cell["reason"]
    p = pay.sheet(*args)["people"]["driver"]
    assert p["exits"] == p["unpriced_exits"] == 1 and p["estimate"] is None


def test_dispatcher_revision_protects_grid_draft(payroll, grid):
    journal, _, tokens = payroll
    service, args, _ = grid
    service.save(*args, 1, [_mark(service.read(*args))])
    draft = _mark(service.read(*args))
    dispatch = tokens["dispatch"]
    row = journal.transition(dispatch, draft["id"], draft["revision"], "approved")
    journal.transition(dispatch, row["id"], row["revision"], "draft", "Сверка явки")
    assert _cell(service.read(*args))["locked"]
    with pytest.raises(ValueError):
        service.save(*args, 1, [dict(draft, marked=False)])
    assert journal.get(dispatch, draft["id"])["status"] == "draft"


def test_permissions_validation_and_atomic_save(payroll, grid):
    journal, _, tokens = payroll
    service, args, _ = grid
    before = service.read(*args)
    first, second = _mark(before), _mark(before, NEXT)
    for role in ("driver", "dispatch"):
        with pytest.raises(PermissionError):
            service.read(tokens[role], *args[1:])
        with pytest.raises(PermissionError):
            service.save(tokens[role], *args[1:], 1, [first])
    with pytest.raises(PermissionError):
        service.save(args[0], "other", MONTH, 1, [first])
    for number in (True, 0, 4):
        with pytest.raises(ValueError):
            service.save(*args, number, [first])
    for patch in (dict(marked=1), dict(day=DAY), dict(day="2026-10-01"), dict(day="2026-11-02"),
                  dict(employee="both"), dict(employer_id=-1), dict(id=14, revision=1)):
        with pytest.raises(ValueError):
            service.save(*args, 1, [first, dict(second, **patch)], approve=True)
    assert service.read(*args) == before
    journal.auth.set_payroll_delegate("dispatch", organization_id="default", enabled=True)
    service.save(tokens["dispatch"], *args[1:], 1, [first])
    assert _cell(service.read(*args))["status"] == "draft"


def test_concurrent_confirmation_cannot_double_pay(payroll, grid):
    _, pay, _ = payroll
    service, args, _ = grid
    item = _mark(service.read(*args))

    def save():
        try:
            return service.save(*args, 1, [item], approve=True)
        except ValueError:
            return 0

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [pool.submit(save) for _ in range(2)]
    assert sum(job.result() for job in results) == 1
    assert pay.sheet(*args)["people"]["driver"]["base"] == 205050
