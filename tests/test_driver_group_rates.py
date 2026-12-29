"""Dated repair rates for the actual driver's job group, scoped to a single payroll."""

import pytest
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts
from test_shift_roles import data

from rag_catalog.core.shift_payroll import statement_changes
from rag_catalog.ui.shift_pay_reports import render

ORG = "default"
MONTH = "2026-10"
START = "2026-10-01"
LOADER = "default:loader"
CAR = "default:car"


def test_job_title_printed_only_after_confirmation_and_escaped(payroll):
    journal, service, tokens = payroll
    boss = tokens["cloud"]
    _approved(payroll)
    _rate(payroll, "", 200)
    with journal._connection() as conn:
        conn.execute("INSERT INTO shift_driver_suggestions VALUES(?,?,?,?,?)",
                     (ORG, "driver", LOADER, "Квиток", 0))
    sheet = service.sheet(boss, ORG, MONTH)
    assert "Водитель погрузчика" not in render(sheet, "Org", MONTH, employee="driver")
    journal.set_driver_group(boss, ORG, "driver", LOADER, START)
    sheet = service.sheet(boss, ORG, MONTH)
    assert "Водитель погрузчика" in render(sheet, "Org", MONTH, employee="driver")
    assert "Водитель погрузчика" in render(sheet, "Org", MONTH, order="driver_group")
    journal.save_driver_group(boss, ORG, "Погрузчики", group_id=LOADER, revision=0, title="Машинист <погрузчика>")
    sheet = service.sheet(boss, ORG, MONTH)
    assert "Машинист &lt;погрузчика&gt;" in render(sheet, "Org", MONTH, employee="driver")


def _approved(payroll, employee="driver", **changes):
    journal, _, tokens = payroll
    fields = dict(data(), employee=employee, hours=0, repair_hours=2)
    row = journal.save(tokens["dispatch"], {**fields, **changes})
    journal.transition(tokens["dispatch"], row["id"], row["revision"], "approved")
    return row["id"]


def _rate(payroll, group, price, **changes):
    _, service, tokens = payroll
    terms = dict(code="repair", target="pay", unit="hour", since=START, driver_group=group, price=price)
    return service.save_time_rate(tokens["cloud"], ORG, **{**terms, **changes})


def test_same_day_and_location_do_not_share_repair_price_across_groups(payroll):
    journal, service, tokens = payroll
    boss = tokens["cloud"]
    journal.set_driver_groups(boss, ORG, START, [("driver", LOADER, ""), ("both", CAR, "")])
    for employee in ("driver", "both"):
        _approved(payroll, employee, entry_type="attendance", equipment="", repair_hours=1.5)
    _rate(payroll, "", 100)
    _rate(payroll, LOADER, 450)
    _rate(payroll, CAR, "3.25", unit="minute")
    sheet = service.sheet(boss, ORG, MONTH)
    hourly = {r["employee"]: r for r in sheet["hourly"]}
    assert len(sheet["time_rates"]) == 3
    assert hourly["driver"]["price"] == 45000
    assert hourly["driver"]["rate_driver_group"] == LOADER
    assert hourly["both"]["rate_driver_group"] == CAR
    assert hourly["both"]["price"] == 19500 and hourly["both"]["per_minute"]
    assert sheet["people"]["driver"]["estimate"] == 67500
    assert sheet["people"]["both"]["estimate"] == 29250


def test_shift_date_controls_membership_and_rates_including_removal(payroll):
    journal, service, tokens = payroll
    boss = tokens["cloud"]
    args = boss, ORG, "driver"
    journal.set_driver_group(*args, LOADER, "2026-10-07")
    journal.set_driver_group(*args, CAR, "2026-10-09", previous=LOADER)
    journal.set_driver_group(*args, "", "2026-10-11", previous=CAR)
    for day in range(6, 12):
        _approved(payroll, work_date=f"2026-10-{day:02d}")
    journal.add_rate(boss, organization_id=ORG, work="Ремонт", unit="hour", price=190,
                     since=START, equipment="Truck", workplace="Site")
    _rate(payroll, "", 130)
    _rate(payroll, LOADER, 350)
    _rate(payroll, LOADER, 370, since="2026-10-08")
    _rate(payroll, CAR, 220, since="2026-10-10")
    sheet = service.sheet(boss, ORG, MONTH)
    assert [(r["driver_group"], r["rate_driver_group"], r["price"]) for r in sheet["hourly"]] == [
        ("", "", 19000), (LOADER, LOADER, 35000), (LOADER, LOADER, 37000),
        (CAR, "", 19000), (CAR, CAR, 22000), ("", "", 19000),
    ]
    assert sheet["people"]["driver"]["driver_group"] == ""
    assert sheet["people"]["driver"]["estimate"] == 2 * (190 + 350 + 370 + 190 + 220 + 190) * 100


def test_group_scope_and_single_shift_override_preserve_other_components(payroll):
    journal, service, tokens = payroll
    boss = tokens["cloud"]
    journal.set_driver_group(boss, ORG, "driver", LOADER, START)
    shift = _approved(payroll, hours=3, extra_minutes={"transfer": 30})
    _rate(payroll, "", 500, code="work")
    _rate(payroll, "", 250, code="transfer")
    _rate(payroll, "", 200, equipment="Truck", workplace="Site")
    _rate(payroll, LOADER, 300)
    _rate(payroll, LOADER, 320, workplace="Site")
    _rate(payroll, LOADER, 340, equipment="Truck", workplace="Site")
    period = boss, ORG, MONTH
    before = service.sheet(*period)
    assert before["people"]["driver"]["estimate"] == (3 * 500 + 2 * 340 + 125) * 100
    repair = next(r for r in before["hourly"] if r["component"] == "repair")
    args = boss, ORG, shift, "repair"
    service.set_hourly_price(*args, "333.33", revision=repair["revision"], override_id=None)
    changed = service.sheet(*period)
    lines = {r["component"]: r for r in changed["hourly"]}
    assert {k: v["price"] for k, v in lines.items()} == {"work": 50000, "repair": 33333, "transfer": 25000}
    assert lines["repair"]["driver_group"] == LOADER
    assert lines["repair"]["manual"] and not lines["repair"]["rate_driver_group"]
    assert changed["people"]["driver"]["estimate"] == 150000 + 2 * 33333 + 12500
    service.set_hourly_price(*args, None, revision=repair["revision"], override_id=lines["repair"]["override_id"])
    restored = service.sheet(*period)
    assert restored["people"]["driver"]["estimate"] == before["people"]["driver"]["estimate"]
    assert next(r for r in restored["hourly"] if r["component"] == "repair")["rate_driver_group"] == LOADER


def test_rename_keeps_print_fingerprint_but_correcting_price_invalidates_it(payroll):
    journal, service, tokens = payroll
    boss = tokens["cloud"]
    group = journal.save_driver_group(boss, ORG, "Автобусы")
    journal.set_driver_group(boss, ORG, "driver", group, START)
    _approved(payroll)
    first = _rate(payroll, group, 300)
    alternative = _rate(payroll, CAR, 225)
    period = boss, ORG, MONTH
    snapshot = service.sheet(*period)["snapshot"]
    service.prepare_statement(*period, -1, expected=snapshot, previous=None)
    journal.save_driver_group(boss, ORG, "Водители автобусов", group_id=group, revision=1)
    renamed = service.sheet(*period)
    assert renamed["snapshot"] == snapshot and not statement_changes(renamed, -1)
    assert renamed["hourly"][0]["rate_driver_group_name"] == "Водители автобусов"
    assert renamed["people"]["driver"]["driver_group_name"] == "Водители автобусов"
    assert next(r for r in renamed["time_rates"] if r["id"] == first)["driver_group_name"] == "Водители автобусов"
    corrected = _rate(payroll, group, 325, previous=first)
    for stale in (None, first, alternative):
        with pytest.raises(ValueError, match="Тариф"):
            _rate(payroll, group, 1, previous=stale)
    changed = service.sheet(*period)
    assert {r["id"] for r in changed["time_rates"]} == {corrected, alternative}
    assert changed["people"]["driver"]["estimate"] == 65000
    assert statement_changes(changed, -1) == [(changed["people"]["driver"]["name"], "Изменён")]


def test_only_employee_repair_accepts_a_group_and_only_in_its_organization(payroll):
    journal, service, tokens = payroll
    boss = tokens["cloud"]
    assert journal.auth.create_employee_organization(admin_username="admin", organization_id="west", name="West")["ok"]
    for code, target in (("transfer", "pay"), ("work", "pay"), ("work", "bill"), ("repair", "bill")):
        with pytest.raises(ValueError):
            _rate(payroll, LOADER, 200, code=code, target=target)
    foreign = journal.save_driver_group(boss, "west", "Автобусы")
    for invalid in ("west:loader", foreign, "unlisted"):
        with pytest.raises(ValueError, match="группу водителей"):
            _rate(payroll, invalid, 200)
    with pytest.raises(PermissionError):
        service.save_time_rate(tokens["dispatch"], ORG, code="repair", target="pay", unit="hour",
                               since=START, driver_group=LOADER, price=200)
    west = service.save_time_rate(boss, "west", code="repair", target="pay", unit="hour",
                                  since=START, driver_group=foreign, price=230)
    assert [r["id"] for r in service.sheet(boss, "west", MONTH)["time_rates"]] == [west]
    assert not service.sheet(boss, ORG, MONTH)["time_rates"]
