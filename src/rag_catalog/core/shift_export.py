"""Tabular exports of authorized journal rows, with a fixed set of public columns."""

import csv
import re
import subprocess
from datetime import date, time
from io import BytesIO, StringIO
from pathlib import Path
from tempfile import TemporaryDirectory

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter


_INVALID_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")

# Keep the CSV contract in the same order as the spreadsheet columns.
_COLUMNS = (
    ("id", "ID", 10), ("work_date", "Дата", 15), ("shift_number", "Смена", 11),
    ("employee_name", "Фактический исполнитель", 30), ("organization", "Организация", 24),
    ("equipment", "Фактическая техника", 32), ("workplace", "Объект", 25), ("partner", "Контрагент", 29),
    ("waybill_number", "Путевой лист", 18), ("regular_hours", "Работа, ч", 13), ("breaks", "Перерывы, ч", 15),
    ("status", "Статус", 19), ("comment", "Комментарий", 44), ("assigned_employee_name", "Сотрудник по назначению", 30),
    ("assigned_equipment", "Техника по назначению", 32), ("registration_number", "Госномер фактической техники", 23),
    ("assigned_registration_number", "Госномер по назначению", 23),
    ("time_from", "Начало", 13), ("time_to", "Окончание", 15), ("repair_hours", "Ремонт, ч", 13),
    ("trips", "Рейсы", 12), ("extra_time", "Другие виды времени, ч:мин", 28),
    ("tonnes", "Груз, т", 13), ("unloaded_tonnes", "Выгрузка, т", 15),
)


def _values(row):
    from .work_shifts import STATUS_LABELS

    data = dict(row, regular_hours=row["work_minutes"] / 60, breaks=row["break_minutes"] / 60,
                repair_hours=row["repair_minutes"] / 60, status=STATUS_LABELS[row["status"]])
    return [data[key] for key, _, _ in _COLUMNS]


def _csv(rows):
    stream = StringIO(newline="")
    writer = csv.writer(stream, delimiter=";")
    writer.writerow([label for _, label, _ in _COLUMNS])
    for row in rows:
        # CSV quoting preserves delimiters but does not prevent spreadsheet formulas.
        writer.writerow(["'" + v if isinstance(v, str) and v.lstrip().startswith(("=", "+", "-", "@")) else v
                         for v in _values(row)])
    return stream.getvalue().encode("utf-8-sig")


def _xlsx(rows):
    book = Workbook(write_only=True)
    sheet = book.create_sheet("Журнал смен")
    last = get_column_letter(len(_COLUMNS))
    sheet.freeze_panes = "D3"
    sheet.sheet_view.showGridLines = False
    sheet.auto_filter.ref = f"A2:{last}{len(rows)+2}"
    sheet.merged_cells.add(f"A1:{last}1")
    sheet.print_title_rows = "1:2"
    sheet.page_setup.orientation = "landscape"
    for col, (_, _, width) in enumerate(_COLUMNS, 1):
        sheet.column_dimensions[get_column_letter(col)].width = width
    sheet.row_dimensions[1].height = 30
    sheet.row_dimensions[2].height = 42
    title = WriteOnlyCell(sheet, f"Журнал смен и путевых листов  ·  Смен: {len(rows)}")
    title.font = Font(name="Arial", bold=True, size=14, color="FFFFFF")
    title.fill = PatternFill("solid", fgColor="173352")
    title.alignment = Alignment(vertical="center", indent=1)
    sheet.append([title])
    header = []
    for _, label, _ in _COLUMNS:
        cell = WriteOnlyCell(sheet, label)
        cell.font = Font(name="Arial", bold=True, size=10, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="236086")
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        header.append(cell)
    sheet.append(header)

    stripe = PatternFill("solid", fgColor="EFF5FA")
    wrapped = Alignment(vertical="center", wrap_text=True)
    for index, row in enumerate(rows):
        cells = []
        for (key, _, _), value in zip(_COLUMNS, _values(row)):
            if key == "work_date":
                value = date.fromisoformat(value)
            elif key in ("time_from", "time_to") and value:
                value = time.fromisoformat(value)
            cell = WriteOnlyCell(sheet)
            if isinstance(value, str):
                cell.value = _INVALID_XML.sub("", value)
                cell.data_type = "s"  # Preserve literal waybill numbers, leading zeroes, "=" and "#N/A".
            else:
                cell.value = value
            if key == "work_date":
                cell.number_format = "dd.mm.yyyy"
            elif key in ("time_from", "time_to"):
                cell.number_format = "hh:mm"
            elif key in ("regular_hours", "breaks", "repair_hours"):
                cell.number_format = "0.00##"
            elif key in ("tonnes", "unloaded_tonnes"):
                cell.number_format = "0.000"
            if index % 2:
                cell.fill = stripe
            cell.alignment = wrapped
            cells.append(cell)
        sheet.append(cells)
    output = BytesIO()
    book.save(output)
    return output.getvalue()


def convert_office(content: bytes, source: str, target: str) -> bytes:
    """Convert a generated shift export in a private, disposable LibreOffice profile."""
    from .extractors.files import _libreoffice_environment, _resolve_soffice

    if (source, target) == ("xlsx", "xls"):
        spec, signature = "xls:MS Excel 97", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
    elif (source, target) == ("docx", "pdf"):
        spec, signature = "pdf:writer_pdf_Export", b"%PDF-"
    else:
        raise ValueError("Неподдерживаемое преобразование журнала смен.")
    executable = _resolve_soffice()
    if not executable:
        raise ValueError(f"Для выгрузки {target.upper()} установите LibreOffice на сервере.")
    with TemporaryDirectory(prefix="shift-export-") as temp:
        folder = Path(temp).resolve()
        document = folder / f"journal.{source}"
        document.write_bytes(content)
        try:
            subprocess.run(
                [executable, "-env:UserInstallation=" + (folder / "profile").as_uri(),
                 "--headless", "--norestore", "--convert-to", spec, "--outdir", str(folder), str(document)],
                cwd=folder, env=_libreoffice_environment(), capture_output=True, timeout=90,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), check=True,
            )
            output = document.with_suffix("." + target).read_bytes()
        except (OSError, subprocess.SubprocessError) as exc:
            raise ValueError(f"Не удалось подготовить {target.upper()}. Проверьте установку LibreOffice.") from exc
        if not output.startswith(signature):
            raise ValueError(f"LibreOffice вернул некорректный файл {target.upper()}.")
        return output


def render_table(format: str, rows: list[dict]) -> bytes:
    if format == "csv":
        return _csv(rows)
    if format == "xlsx":
        return _xlsx(rows)
    if format == "xls":
        return convert_office(_xlsx(rows), "xlsx", "xls")
    raise ValueError("Выберите формат CSV, XLS или XLSX.")
