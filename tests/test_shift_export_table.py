"""Read back journal exports in each spreadsheet format."""

import csv
from copy import deepcopy
from datetime import datetime, time
from io import BytesIO, StringIO
from types import SimpleNamespace

import pytest
import xlrd
from openpyxl import load_workbook

from rag_catalog.core.extractors import files
from rag_catalog.core.shift_export import convert_office, render_table
from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture
def rows(tmp_path):
    user = dict(username="driver", display_name="Алёна Серова", role="driver", status="active")
    auth = SimpleNamespace(get_user_by_session=lambda token: user, get_user=lambda username: user,
                           list_users=lambda: [user])
    journal = WorkShiftJournal(tmp_path / "shifts.db", auth)
    journal.save("driver", dict(work_date="2026-11-28", shift_number=2, organization="ООО Спецмаш",
        equipment="КамАЗ", workplace="Стройка", partner="#N/A", waybill_number="0012", hours=10.5,
        breaks=0.25, repair_hours=1, time_from="20:00", time_to="07:45", comment='=1+2'))
    row, = journal.list("driver", date_from="2026-11-01", date_to="2026-11-30")["rows"]
    row.update(assigned_equipment="  +Техника", registration_number="@123", assigned_registration_number="-42",
               trips=9, tonnes=35.125, unloaded_tonnes=35.1, private_price="НЕ ВЫГРУЖАТЬ")
    return [row, dict(row, id=2, waybill_number="=2+3", comment='строка; "кавычки"\nещё строка')]


def test_csv_contract_and_literal_text(rows):
    before = deepcopy(rows)
    content = render_table("csv", rows)
    assert rows == before
    assert content.startswith(b"\xef\xbb\xbf")
    text = content.decode("utf-8-sig")
    assert "НЕ ВЫГРУЖАТЬ" not in text
    first, second = csv.DictReader(StringIO(text), delimiter=";")
    assert len(first) == 24
    assert first["Статус"] == "На проверке" and first["Путевой лист"] == "0012"
    assert first["Работа, ч"] == "10.5" and first["Перерывы, ч"] == "0.25"
    assert first["Фактический исполнитель"] == "Алёна Серова"
    assert first["Комментарий"] == "'=1+2" and second["Путевой лист"] == "'=2+3"
    assert first["Техника по назначению"] == "'  +Техника"
    assert first["Госномер фактической техники"] == "'@123" and first["Госномер по назначению"] == "'-42"
    assert second["Комментарий"] == rows[1]["comment"]


def test_xlsx_preserves_types_filters_and_literal_text(rows):
    rows[0]["workplace"] = "Участок\x01\uffff №2"
    before = deepcopy(rows)
    sheet = load_workbook(BytesIO(render_table("xlsx", rows))).active
    assert rows == before
    assert "Журнал смен" in sheet["A1"].value and sheet.freeze_panes == "D3"
    assert sheet.auto_filter.ref == "A2:X4"
    assert sheet.column_dimensions["D"].width >= 24
    assert sheet["B3"].value == datetime(2026, 11, 28)
    assert sheet["R3"].value == time(20) and sheet["S3"].value == time(7, 45)
    assert sheet["J3"].value == 10.5 and sheet["T3"].value == 1 and sheet["W3"].value == 35.125
    assert sheet["D3"].value == "Алёна Серова" and sheet["G3"].value == "Участок №2"
    assert sheet["H3"].value == "#N/A" and sheet["I3"].value == "0012"
    assert sheet["M3"].value == "=1+2" and sheet["I4"].value == "=2+3"
    assert all(c.data_type not in {"f", "e"} and c.value != "НЕ ВЫГРУЖАТЬ" for line in sheet for c in line)


@pytest.mark.skipif(not files._resolve_soffice(), reason="LibreOffice required to convert XLS")
def test_xls_biff8_unicode_dates_and_literal_text(rows):
    book = xlrd.open_workbook(file_contents=render_table("xls", rows))
    sheet = book.sheet_by_index(0)
    assert book.biff_version == 80 and sheet.ncols == 24
    assert sheet.cell_value(2, 3) == "Алёна Серова" and sheet.cell_value(2, 4) == "ООО Спецмаш"
    assert sheet.cell_type(2, 1) == xlrd.XL_CELL_DATE
    assert xlrd.xldate_as_datetime(sheet.cell_value(2, 1), book.datemode) == datetime(2026, 11, 28)
    assert sheet.cell_value(2, 9) == 10.5 and sheet.cell_value(2, 22) == 35.125
    assert sheet.cell_value(2, 8) == "0012" and sheet.cell_value(2, 7) == "#N/A"
    assert sheet.cell_type(2, 12) == xlrd.XL_CELL_TEXT and sheet.cell_value(2, 12) == "=1+2"
    assert sheet.cell_type(3, 8) == xlrd.XL_CELL_TEXT and sheet.cell_value(3, 8) == "=2+3"


def test_reject_unsupported_conversion_and_missing_libreoffice(monkeypatch):
    monkeypatch.setattr(files, "_resolve_soffice", lambda: "")
    with pytest.raises(ValueError, match="Неподдерживаемое"):
        convert_office(b"", "xlsx", "pdf")
    with pytest.raises(ValueError, match="LibreOffice"):
        convert_office(b"", "docx", "pdf")
    with pytest.raises(ValueError, match="LibreOffice"):
        render_table("xls", [])
    with pytest.raises(ValueError, match="формат"):
        render_table("docx", [])
    assert load_workbook(BytesIO(render_table("xlsx", []))).active.auto_filter.ref == "A2:X2"
