from copy import deepcopy
from io import BytesIO

import pytest
from docx import Document
from docx.enum.section import WD_ORIENT

from rag_catalog.core.shift_export_document import render_document

PERIOD = ("2026-11-01", "2026-11-30")


@pytest.fixture
def rows():
    first = dict(work_date="2026-11-24", shift_number=2, waybill_number="ПЛ-034", employee_name="Иван Петров",
                 organization="ООО «Мост»", equipment="КамАЗ · гос. Е 112 АА", registration_number="Е 112 АА",
                 workplace="Склад", partner="ООО «Песок»", status="approved", time_from="08:00", time_to="17:00",
                 work_minutes=480, repair_minutes=18, break_minutes=42, trips=4, tonnes=123.456, unloaded_tonnes=90,
                 extra_time="Дежурство 1:15", comment="Груз < 150 т & пломба\x0b цела",
                 employee="private-login", work_lines='[{"rate": "private-rate"}]', created_by="private-author")
    second = dict(first, work_date="2026-11-22", waybill_number="ПЛ-022", employee_name="Пётр Иванов",
                  assigned_employee_name="Илья Зотов", assigned_equipment="ГАЗ", assigned_registration_number="А 313 ВК",
                  equipment="МАЗ", registration_number="Н 321 ХХ", work_minutes=479, repair_minutes=43,
                  status="draft", comment="", trips=0, unloaded_tonnes=None)
    return [first, second]


@pytest.mark.parametrize("kind", ["docx", "txt"])
def test_shift_print_preserves_order_totals_and_display_fields(kind, rows):
    before = deepcopy(rows)
    raw = render_document(kind, rows, *PERIOD)
    assert rows == before
    if kind == "docx":
        doc = Document(BytesIO(raw))
        section = doc.sections[0]
        assert section.orientation == WD_ORIENT.LANDSCAPE
        assert (round(section.page_width.mm), round(section.page_height.mm)) == (297, 210)
        table, = doc.tables
        assert table.rows[0]._tr.xpath("./w:trPr/w:tblHeader")
        assert table.rows[1]._tr.xpath("./w:trPr/w:cantSplit")
        assert len(table.rows) == 4  # column headings, one shift, its comment, the second shift
        assert len(table.rows[2]._tr.tc_lst) == 1
        text = "\n".join(p.text for p in doc.paragraphs)
        text += "\n".join(cell.text for row in table.rows for cell in row.cells)
    else:
        text = raw.decode("utf-8-sig")
        assert "\r\n" in text
    assert text.index("ПЛ-034") < text.index("ПЛ-022")
    for value in ("01.11.2026", "30.11.2026", "Всего смен — 2", "Работа, ч:мин — 15:59", "Ремонт, ч:мин — 1:01",
                  "Смена 2", "24.11.2026", "08:00–17:00", "Иван Петров", "ООО «Мост»", "КамАЗ", "Н 321 ХХ",
                  "Склад", "ООО «Песок»", "Перерыв 0:42", "Рейсы 4", "Груз 123,456 т", "Выгрузка 90 т",
                  "Дежурство 1:15", "Подтверждено", "Черновик", "Груз < 150 т & пломба цела",
                  "Илья Зотов", "А 313 ВК"):
        assert value in text
    assert text.count("Е 112 АА") == 1
    assert "private-" not in text


def test_empty_shift_print_and_unsupported_format():
    assert "Всего смен — 0" in render_document("txt", [], *PERIOD).decode("utf-8-sig")
    assert len(Document(BytesIO(render_document("docx", [], *PERIOD))).tables[0].rows) == 1
    with pytest.raises(ValueError):
        render_document("html", [], *PERIOD)
