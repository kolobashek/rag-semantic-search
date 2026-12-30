"""Dated job terms are private to payroll and do not assign employees."""

from pathlib import Path

import pytest
from test_employee_access_browser import ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts

from rag_catalog.core.driver_groups import Roster
from rag_catalog.core.work_shifts import WorkShiftJournal

CAR = "default:car"
TERMS = dict(since="2026-03-01", pay_day=25, per_shift=True, shift_cents=150050)


def test_terms_are_effective_by_date_and_revision(payroll):
    journal, _, tokens = payroll
    args = tokens["cloud"], "default"
    initial = next(g for g in journal.driver_groups(*args, terms_on="2026-02-01") if g["id"] == CAR)
    assert initial["terms"] == dict(since="", pay_day=25, per_shift=True, shift_cents=None)
    save = *args, initial["name"]
    journal.save_driver_group(*save, group_id=CAR, revision=0, terms=TERMS)
    revised = dict(TERMS, since="2026-03-20", pay_day=15, shift_cents=160000)
    journal.save_driver_group(*save, group_id=CAR, revision=1, terms=revised)
    corrected = dict(revised, shift_cents=170000)
    with pytest.raises(ValueError, match="изменена"):
        journal.save_driver_group(*save, group_id=CAR, revision=1, terms=corrected)
    journal.save_driver_group(*save, group_id=CAR, revision=2, terms=corrected)
    normal = dict(TERMS, since="2026-04-01", pay_day=0, per_shift=False, shift_cents=None)
    journal.save_driver_group(*save, group_id=CAR, revision=3, terms=normal)
    with journal._connection() as conn:
        roster = Roster(conn, ["default"], "2026-04-30")
    assert roster.terms(CAR, "2026-02-28") == initial["terms"]
    assert roster.terms("default:driver_mechanic", "2026-02-28") == initial["terms"]
    assert roster.terms(CAR, "2026-03-01") == TERMS
    assert roster.terms(CAR, "2026-03-19") == TERMS
    assert roster.terms(CAR, "2026-03-20") == corrected
    assert roster.terms(CAR, "2026-04-01") == normal
    assert roster.terms("", "2026-03-01") == dict(normal, since="")
    assert not roster.history


def test_private_terms_and_dispatcher_edits(payroll):
    journal, _, tokens = payroll
    owner, dispatcher = tokens["cloud"], tokens["dispatch"]
    key = journal.save_driver_group(owner, "default", "Группа", terms=TERMS)
    for token in (owner, dispatcher):
        assert not any("terms" in g for g in journal.driver_groups(token, "default"))
    assert not any("terms" in g for g in journal.driver_groups(dispatcher, "default", terms_on=TERMS["since"]))
    with pytest.raises(PermissionError):
        journal.save_driver_group(dispatcher, "default", "Группа", group_id=key, revision=1, terms=TERMS)
    with pytest.raises(PermissionError):
        journal.save_driver_group(dispatcher, "default", "Новая", terms=TERMS)
    journal.save_driver_group(dispatcher, "default", "Переименованная", group_id=key, revision=1)
    after = next(g for g in journal.driver_groups(owner, "default", terms_on=TERMS["since"]) if g["id"] == key)
    assert after["name"] == "Переименованная" and after["terms"] == TERMS
    with journal._connection() as conn:
        assert Roster(conn, ["other"], "2026-12-01").terms(key, TERMS["since"])["shift_cents"] is None


def test_invalid_terms_roll_back_group_edits(payroll):
    journal, _, tokens = payroll
    args = tokens["cloud"], "default"
    for patch in (dict(since="2026-02-29"), dict(since="20260301"), dict(since=""), dict(pay_day=1),
                  dict(pay_day=False), dict(per_shift=0), dict(shift_cents=True), dict(shift_cents=12.3),
                  dict(shift_cents=-1), dict(shift_cents=0), dict(per_shift=False), dict(employee="driver")):
        with pytest.raises(ValueError):
            journal.save_driver_group(*args, "Изменение", group_id=CAR, revision=0, terms=dict(TERMS, **patch))
    after = next(g for g in journal.driver_groups(*args) if g["id"] == CAR)
    assert after["revision"] == 0 and after["name"] != "Изменение"


def test_group_terms_ui(office, pages):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    user = "terms-owner"
    assert auth.admin_create_user(username=user, password=password, roles=["user"],
                                  organization_id="north", must_change_password=False)
    auth.set_payroll_owner(user)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=user)
    sign_in(page, url, user, password)
    view = page.locator(".rag-payroll-view")
    view.get_by_label("Организация журнала", exact=True).click()
    page.get_by_role("option", name=ORG, exact=True).click()
    view.get_by_role("tab", name="Тарифы", exact=True).click()
    view.get_by_role("button", name="Должности", exact=True).click()
    manager = page.get_by_role("dialog").first
    manager.get_by_role("tab", name="Справочник", exact=True).click()
    default = manager.get_by_role("row").filter(has_text="Водитель легкового автомобиля")
    expect(default).to_contain_text("25-го")
    expect(default).to_contain_text("За выход")
    manager.get_by_role("button", name="Добавить должность", exact=True).click()
    editor = page.get_by_role("dialog").last
    label = "Тестовая должность"
    editor.get_by_label("Должность", exact=True).fill(label)
    editor.get_by_label("День выплаты", exact=True).click()
    page.get_by_role("option", name="25-го", exact=True).click()
    editor.get_by_label("Условия с", exact=True).fill(TERMS["since"])
    editor.get_by_role("radio", name="За выход", exact=True).click()
    editor.get_by_label("Ставка за выход, ₽", exact=True).fill("1500,50")
    editor.get_by_role("button", name="Сохранить", exact=True).click()
    row = manager.get_by_role("row").filter(has_text=label)
    expect(row).to_contain_text("1500.50")
    expect(row).to_contain_text("01.03.2026")
    expect(row).to_contain_text("25-го")
    group = next(g for g in journal.driver_groups(token, "north", terms_on=TERMS["since"]) if g["name"] == label)
    assert group["terms"] == TERMS
    assert group["title"] == label
    row.dblclick()
    editor.get_by_label("Условия с", exact=True).fill("2026-04-01")
    editor.get_by_label("Ставка за выход, ₽", exact=True).fill("2100")
    editor.get_by_role("button", name="Сохранить", exact=True).click()
    expect(row).to_contain_text("2100.00")
    manager.get_by_label("Условия на дату", exact=True).fill("2026-03-31")
    expect(row).to_contain_text("1500.50")
