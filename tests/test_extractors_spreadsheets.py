from __future__ import annotations

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from openpyxl import Workbook

from rag_catalog.core.extractors.files import extract_spreadsheet_document, extract_xlsx, extract_xlsx_document


def _write_case_broken_shared_strings_xlsx(path: Path) -> None:
    """Create a minimal XLSX where sharedStrings uses a non-standard capital S."""
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
  <Override PartName="/xl/SharedStrings.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>
  <Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
</Types>""",
        )
        zf.writestr(
            "_rels/.rels",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>""",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" Target="SharedStrings.xml"/>
  <Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
</Relationships>""",
        )
        zf.writestr(
            "xl/workbook.xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Прайс" sheetId="1" r:id="rId1"/></sheets>
</workbook>""",
        )
        zf.writestr(
            "xl/styles.xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>
  <fills count="1"><fill><patternFill patternType="none"/></fill></fills>
  <borders count="1"><border/></borders>
  <cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
  <cellXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/></cellXfs>
  <cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>
</styleSheet>""",
        )
        zf.writestr(
            "xl/SharedStrings.xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="2" uniqueCount="2">
  <si><t>Артикул</t></si>
  <si><t>Алмаз</t></si>
</sst>""",
        )
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c></row>
  </sheetData>
</worksheet>""",
        )


def _write_missing_shared_strings_xlsx(path: Path) -> None:
    """Create a minimal XLSX with inline strings and no sharedStrings.xml part."""
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
  <Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
</Types>""",
        )
        zf.writestr(
            "_rels/.rels",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>""",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
  <Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" Target="sharedStrings.xml"/>
</Relationships>""",
        )
        zf.writestr(
            "xl/workbook.xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Прайс" sheetId="1" r:id="rId1"/></sheets>
</workbook>""",
        )
        zf.writestr(
            "xl/styles.xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>
  <fills count="1"><fill><patternFill patternType="none"/></fill></fills>
  <borders count="1"><border/></borders>
  <cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
  <cellXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/></cellXfs>
  <cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>
</styleSheet>""",
        )
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="inlineStr"><is><t>Артикул</t></is></c>
      <c r="B1" t="inlineStr"><is><t>Алмаз</t></is></c>
    </row>
    <row r="2">
      <c r="A2"><v>22.02</v></c>
      <c r="B2"><v>24</v></c>
    </row>
  </sheetData>
</worksheet>""",
        )


def test_read_only_xlsx_uses_rows_beyond_incorrect_dimensions(tmp_path: Path) -> None:
    source = tmp_path / "source.xlsx"
    exported = tmp_path / "exported.xlsx"
    wb = Workbook()
    wb.active["C7"] = "First visible record"
    wb.active["D12"] = "Last visible record"
    wb.save(source)
    with ZipFile(source) as src, ZipFile(exported, "w") as dst:
        for name in src.namelist():
            data = src.read(name)
            if name == "xl/worksheets/sheet1.xml":
                assert b'dimension ref="C7:D12"' in data
                data = data.replace(b'dimension ref="C7:D12"', b'dimension ref="A1"')
            dst.writestr(name, data)

    text = extract_xlsx(exported)
    assert "First visible record" in text and "Last visible record" in text
    doc = extract_xlsx_document(exported, skip_ocr=True)
    assert [(b.row_start, b.text) for b in doc.blocks] == [
        (7, "First visible record"), (12, "Last visible record"),
    ]
    assert len(extract_xlsx_document(exported, max_chars=5, skip_ocr=True).blocks) == 1


def test_xls_with_ooxml_contents_and_damaged_styles(tmp_path: Path) -> None:
    from rag_catalog.core.extractors.files import extract_spreadsheet

    original = tmp_path / "export.xls"
    book = Workbook()
    book.active["B4"] = "Example"
    book.save(original)
    assert "Example" in extract_spreadsheet(original)
    assert extract_spreadsheet_document(original, skip_ocr=True).blocks[0].row_start == 4
    broken = tmp_path / "styles.xlsm"
    with ZipFile(original) as src, ZipFile(broken, "w") as dst:
        for name in src.namelist():
            data = src.read(name)
            if name == "xl/styles.xml":
                data = data.replace(b'numFmtId="0"', b'numFmtId="invalid"')
            dst.writestr(name, data)
    assert "Example" in extract_spreadsheet(broken)
    assert "Example" in extract_spreadsheet_document(broken, skip_ocr=True).text


def test_moxcel_as_xlsx_reads_strings_not_formatting(tmp_path: Path) -> None:
    path = tmp_path / "from1c.xlsx"
    header = b"MOXCEL\x00\x08\x00\x01\x00\x0c\x00\xef\xbb\xbf"
    path.write_bytes(header + b'{0,1,"ignore"}\r\n{"#","A ""B"""}\r\n{"#","Next"}')
    assert extract_spreadsheet_document(path).text == 'A "B"\nNext'
    assert extract_spreadsheet_document(path, max_chars=1).text == "A"
    path.write_bytes(header + b"not a cell")
    assert extract_spreadsheet_document(path).read_error


def test_extract_xlsx_tolerates_shared_strings_case(tmp_path: Path) -> None:
    path = tmp_path / "case-broken.xlsx"
    _write_case_broken_shared_strings_xlsx(path)

    text = extract_xlsx(path)

    assert "Лист: Прайс" in text
    assert "Артикул | Алмаз" in text


def test_extract_xlsx_document_returns_sheet_row_blocks(tmp_path: Path) -> None:
    path = tmp_path / "case-broken.xlsx"
    _write_case_broken_shared_strings_xlsx(path)

    doc = extract_xlsx_document(path)

    assert doc.blocks
    assert doc.blocks[0].sheet == "Прайс"
    assert doc.blocks[0].row_start == 1
    assert doc.blocks[0].text == "Артикул | Алмаз"


def test_extract_xlsx_tolerates_missing_shared_strings(tmp_path: Path) -> None:
    path = tmp_path / "missing-shared-strings.xlsx"
    _write_missing_shared_strings_xlsx(path)

    text = extract_xlsx(path)

    assert "Артикул | Алмаз" in text
    assert "22.02 | 24" in text


def test_extract_spreadsheet_document_routes_xlsm_to_openpyxl(tmp_path: Path) -> None:
    path = tmp_path / "macro-enabled.xlsm"
    _write_case_broken_shared_strings_xlsx(path)

    doc = extract_spreadsheet_document(path)

    assert doc.blocks
    assert doc.blocks[0].text == "Артикул | Алмаз"


def test_extract_xlsx_document_skips_formula_rows_without_cached_values(tmp_path: Path) -> None:
    path = tmp_path / "formula-empty.xlsx"
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Данные"
    sheet["A1"] = "Артикул"
    sheet["B1"] = "Количество"
    sheet["AN2"] = "=1+1"
    workbook.save(path)

    doc = extract_xlsx_document(path)

    assert [block.text for block in doc.blocks] == ["Артикул | Количество"]


def test_extract_xlsx_document_skips_separator_only_rows(tmp_path: Path) -> None:
    path = tmp_path / "separator-only.xlsx"
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Данные"
    sheet.append(["---------------------", "---------", "_"])
    sheet.append(["Артикул", "Количество", 5])
    workbook.save(path)

    doc = extract_xlsx_document(path)

    assert [block.text for block in doc.blocks] == ["Артикул | Количество | 5"]
