from io import BytesIO

import pytest
from openpyxl import Workbook
from test_shift_roles import accounts as accounts

from rag_catalog.core.shift_pay_import import parse
from rag_catalog.core.shift_payroll import MonthlyPayroll, statement_changes
from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_pay_reports import render

TEAM = "Отдел"
NAME = "Фёдоров Пётр Иванович"


def export(name=NAME, advance=100, salary=1000, total=1100):
    wb = Workbook()
    sheet = wb.active
    sheet.append(["Организация", None, TEAM + " ООО"])
    sheet.append(["Месяц", None, "Октябрь 2024"])
    sheet.append(["Подразделение", "Выплата зарплаты", "НДФЛ", "Выплата аванса", "Исп. лист",
                  "Всего включено в ведомости", "Всего начислено"])
    sheet.append(["Сотрудник"])
    sheet.append(["Основное", 1000, 77, advance, 20, total, 9999])
    sheet.row_dimensions[5].outlineLevel = 1
    sheet.append([name, salary, 77, advance, 20, 1100, 9999])
    sheet.row_dimensions[6].outlineLevel = 2
    sheet.append(["Итого", 1000, 77, advance, 20, total, 9999])
    sheet.append([None, "=SUM(B5:B7)", "=1/0"])
    out = BytesIO()
    wb.save(out)
    return out.getvalue()


@pytest.fixture
def team(accounts, tmp_path):
    auth, tokens = accounts
    auth.set_payroll_owner("cloud")
    j = WorkShiftJournal(tmp_path / "import.db", auth)
    j.save_reference(tokens["dispatch"], "organization", TEAM)
    employer = j.references(tokens["dispatch"])[0]["id"]
    key = j.save_employee(tokens["dispatch"], offline=True, create=True, display_name=NAME,
                          categories=["truck"], hire_date="2024-01-01", employer_id=employer)
    return j, MonthlyPayroll(j), tokens, key


def test_1c_preview_select_and_replay(team):
    j, service, tokens, key = team
    period = tokens["cloud"], "default", "2024-10"
    args = *period, export(name=NAME.replace("ё", "е"))
    with pytest.raises(PermissionError):
        service.import_payments(tokens["dispatch"], *args[1:])
    with pytest.raises(ValueError, match="2024-10"):
        service.import_payments(*period[:2], "2024-11", args[3])
    preview = service.import_payments(*args)
    assert not service.sheet(*period)["items"]
    assert len(preview["rows"]) == 3 and preview["rows"][2]["reason"]
    with pytest.raises(ValueError):
        service.import_payments(*args, expected=preview, selected=[(6, "alimony")])
    selected = [(6, "card_salary"), (6, "card_advance")]
    assert service.import_payments(*args, expected=preview, selected=selected) == 2
    with pytest.raises(ValueError, match="изменились"):
        service.import_payments(*args, expected=preview, selected=selected)
    second = service.import_payments(*args, include_writs=True)
    assert [r["reason"] for r in second["rows"]] == ["Уже учтено", "Уже учтено", ""]
    assert service.import_payments(*args, include_writs=True, expected=second, selected=[(6, "alimony")]) == 1
    p = service.sheet(*period)["people"][key]
    assert p["debit"] == 112000 and p["gross"] == 0 and p["alimony"] == 2000
    assert service.sheet(*period[:2], "2024-11")["items"] == []
    with pytest.raises(ValueError, match="из 1С"):
        service.record_advance(*period[:2], key, "2024-10-25", 100, day=25, channel="card_advance", receipt_key="x")
    with pytest.raises(ValueError, match="из 1С"):
        service.add_item(*period, key, "card_salary", 1000, "test")


def test_manual_card_payment_conflicts_and_name_and_total_guards(team):
    j, service, tokens, key = team
    period = tokens["cloud"], "default", "2024-10"
    service.record_advance(*period[:2], key, "2024-10-25", 100, day=25, channel="card_advance", receipt_key="x")
    assert "другая запись" in service.import_payments(*period, export())["rows"][0]["reason"]
    with pytest.raises(ValueError, match="итог"):
        parse(export(total=100))
    with pytest.raises(ValueError):
        parse(b"invalid")
    assert "Формула" in service.import_payments(*period, export(salary="=D6"))["rows"][1]["reason"]
    j.save_employee(tokens["dispatch"], offline=True, create=True, display_name=NAME)
    assert "ФИО" in service.import_payments(*period, export())["rows"][1]["reason"]


def test_print_all_order_day_changes_and_revision(team):
    j, service, tokens, key = team
    period = tokens["cloud"], "default", "2024-10"
    service.add_item(*period, key, "bonus", 1000, "test")
    office = j.save_employee(tokens["dispatch"], offline=True, create=True, display_name="Яковлев",
                             categories=["office"])
    service.add_item(*period, office, "bonus", 1500, "test")
    before = service.sheet(*period)
    prepared = service.prepare_statement(*period, -1, expected=before["snapshot"], previous=None)
    first = prepared["print_id"]
    bundle = render(prepared, "org", period[2], mode="bundle")
    assert bundle.count('class="slip"') == 2 and "Утверждаю" in bundle and "break-before:page" in bundle
    assert bundle.index(NAME) < bundle.index("Яковлев")
    slips = render(prepared, "org", period[2], mode="slips", order="day")
    assert slips.index("Яковлев") < slips.index(NAME) and "Утверждаю" not in slips
    assert NAME not in render(prepared, "org", period[2], mode="bundle", day=15)
    assert not statement_changes(service.sheet(*period), -1)
    service.add_item(*period, key, "bonus", 100, "test")
    with pytest.raises(ValueError, match="Расчёт изменился"):
        service.prepare_statement(*period, -1, expected=before["snapshot"], previous=first)
    after = service.sheet(*period)
    assert statement_changes(after, -1) == [(NAME, "Изменён")]
    revision = service.prepare_statement(*period, -1, expected=after["snapshot"], previous=first)
    assert revision["print_id"] != first and not statement_changes(service.sheet(*period), -1)
    assert service.prepare_statement(*period, -1, expected=after["snapshot"], previous=first)["print_id"] == revision["print_id"]
