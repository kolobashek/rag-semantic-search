"""Printable Word and plain-text views of the authorized, filtered shift journal."""

import re
from datetime import date
from io import BytesIO

from docx import Document
from docx.enum.section import WD_ORIENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Mm, Pt, RGBColor

from .work_shifts import STATUS_LABELS

_TITLE = "Журнал смен и путевых листов"
_COLUMNS = (
    ("Дата и смена", 31), ("Путевой лист\nСтатус", 34), ("Сотрудник\nОрганизация", 49),
    ("Техника\nГосномер", 39), ("Объект\nКонтрагент", 46), ("Время, ч:мин", 36), ("Перевозка", 38),
)
_INVALID_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")


def _clean(value):
    return _INVALID_XML.sub("", str(value)).replace("\r\n", "\n").replace("\r", "\n")


def _day(value):
    return date.fromisoformat(value).strftime("%d.%m.%Y")


def _duration(minutes):
    return f"{minutes // 60}:{minutes % 60:02}"


def _equipment(row, prefix=""):
    name = row.get(prefix + "equipment") or ""
    plate = row.get(prefix + "registration_number") or ""
    if plate and plate.casefold() not in name.casefold():
        return f"{name}\n{plate}".strip()
    return name.replace(" · гос. ", "\n").replace(" · борт ", "\nБорт ")


def _cells(row):
    # List display fields explicitly. Never dump a raw journal row or its internal JSON.
    day = f"{_day(row['work_date'])}\nСмена {row['shift_number']}"
    if row.get("time_from") and row.get("time_to"):
        day += f"\n{row['time_from']}–{row['time_to']}"
    bill = "Явка" if row.get("entry_type") == "attendance" else row.get("waybill_number") or "—"
    employee = f"{row['employee_name']}\n{row['organization']}"
    equipment = _equipment(row)
    if row.get("assigned_employee_name"):
        employee += "\nНазначен " + row["assigned_employee_name"]
    if row.get("assigned_equipment"):
        equipment += "\nПо плану " + _equipment(row, "assigned_")
    times = [f"Работа {_duration(row['work_minutes'])}", f"Ремонт {_duration(row['repair_minutes'])}"]
    if row.get("break_minutes"):
        times.append(f"Перерыв {_duration(row['break_minutes'])}")
    if row.get("extra_time"):
        times.append(row["extra_time"].replace("; ", "\n"))
    cargo = []
    if row.get("entry_type") != "attendance" and row.get("trips") is not None:
        cargo.append(f"Рейсы {row['trips']}")
    for field, label in (("tonnes", "Груз"), ("unloaded_tonnes", "Выгрузка")):
        if row.get(field) is not None:
            weight = f"{row[field]:.3f}".rstrip("0").rstrip(".").replace(".", ",")
            cargo.append(f"{label} {weight} т")
    return (day, f"{bill}\n{STATUS_LABELS[row['status']]}", employee, equipment or "—",
            f"{row.get('workplace') or '—'}\n{row.get('partner') or '—'}",
            "\n".join(times), "\n".join(cargo) or "—")


def _text(rows, summary):
    lines = [_TITLE, summary]
    for i, row in enumerate(rows, 1):
        day, bill, employee, equipment, place, times, cargo = (cell.replace("\n", ", ") for cell in _cells(row))
        lines.extend(("", f"{i}. {day}", f"Путевой лист — {bill}", f"Сотрудник и организация — {employee}",
                      f"Техника — {equipment}", f"Объект и контрагент — {place}", times))
        if cargo != "—":
            lines.append(cargo)
        if row.get("comment"):
            lines.append("Комментарий — " + row["comment"])
    return _clean("\n".join(lines) + "\n").replace("\n", "\r\n").encode("utf-8-sig")


def _element(name, **attributes):
    node = OxmlElement("w:" + name)
    for key, value in attributes.items():
        node.set(qn("w:" + key), str(value))
    return node


def _add_row(table, values, *, header=False, shade=False, comment=False, keep_next=False):
    # Append native Word rows directly. Repeated table.cell() lookups rebuild the entire grid.
    tr = table._tbl.add_tr()
    if not comment:
        tr.get_or_add_trPr().append(_element("cantSplit"))
    if header:
        tr.get_or_add_trPr().append(_element("tblHeader"))
    for index, value in enumerate(values):
        cell = tr.add_tc()
        cell.width = Mm(sum(w for _, w in _COLUMNS) if comment else _COLUMNS[index][1])
        if comment:
            cell.grid_span = len(_COLUMNS)
        if header or shade:
            cell.get_or_add_tcPr().append(_element("shd", fill="284760" if header else "F1F5F9"))
        paragraph = cell.p_lst[0]
        if header or keep_next:
            paragraph.get_or_add_pPr().append(_element("keepNext"))
        if index >= 5:
            paragraph.get_or_add_pPr().append(_element("jc", val="right"))
        run = paragraph.add_r()
        if header:
            run.get_or_add_rPr().append(_element("b"))
            run.get_or_add_rPr().append(_element("color", val="FFFFFF"))
        run.text = _clean(value)


def _word(rows, summary):
    doc = Document()
    doc.core_properties.title = _TITLE
    doc.core_properties.author = ""
    doc.core_properties.comments = ""
    section = doc.sections[0]
    section.orientation = WD_ORIENT.LANDSCAPE
    section.page_width, section.page_height = Mm(297), Mm(210)
    section.left_margin = section.right_margin = section.top_margin = Mm(12)
    section.bottom_margin, section.footer_distance = Mm(15), Mm(6)
    normal = doc.styles["Normal"]
    normal.font.name, normal.font.size = "Times New Roman", Pt(10.5)
    normal.paragraph_format.line_spacing = 1.05
    normal.paragraph_format.space_before = normal.paragraph_format.space_after = Pt(3)
    title = doc.styles["Title"]
    title.font.name, title.font.size, title.font.bold = normal.font.name, Pt(18), True
    title.font.color.rgb = RGBColor(0, 0, 0)
    for attr in ("asciiTheme", "hAnsiTheme"):
        title.element.rPr.rFonts.attrib.pop(qn("w:" + attr), None)
    for border in title.element.xpath("./w:pPr/w:pBdr"):
        border.getparent().remove(border)
    doc.add_heading(_TITLE, level=0)
    intro = doc.add_paragraph(summary)
    intro.runs[0].font.size = Pt(12)
    intro.paragraph_format.space_after = Pt(8)
    intro.paragraph_format.keep_with_next = True
    footer = section.footer.paragraphs[0]
    footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
    footer.add_run("Страница ")
    footer._p.append(_element("fldSimple", instr="PAGE"))
    footer.add_run(" из ")
    footer._p.append(_element("fldSimple", instr="NUMPAGES"))

    table = doc.add_table(rows=0, cols=len(_COLUMNS))
    table.autofit = False
    for column, (_, width) in zip(table.columns, _COLUMNS):
        column.width = Mm(width)
    borders = _element("tblBorders")
    for side in ("top", "bottom", "left", "right", "insideH", "insideV"):
        borders.append(_element(side, val="single", sz=4, color="D9D9D9"))
    table._tbl.tblPr.append(borders)
    _add_row(table, [label for label, _ in _COLUMNS], header=True)
    for i, row in enumerate(rows):
        comment = row.get("comment")
        _add_row(table, _cells(row), shade=i % 2, keep_next=bool(comment))
        if comment:
            _add_row(table, ["Комментарий — " + comment], shade=i % 2, comment=True)
    output = BytesIO()
    doc.save(output)
    return output.getvalue()


def render_document(format: str, rows: list[dict], date_from: str, date_to: str) -> bytes:
    if format not in ("docx", "txt"):
        raise ValueError("Выберите формат Word или TXT.")
    work = sum(row["work_minutes"] for row in rows)
    repair = sum(row["repair_minutes"] for row in rows)
    summary = (f"С {_day(date_from)} по {_day(date_to)}     Всего смен — {len(rows)}     "
               f"Работа, ч:мин — {_duration(work)}     Ремонт, ч:мин — {_duration(repair)}")
    return _text(rows, summary) if format == "txt" else _word(rows, summary)
