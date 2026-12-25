"""Read payment columns from the monthly 1C analysis. Never evaluate spreadsheet formulas."""

import calendar
import re
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from io import BytesIO
from xml.etree import ElementTree
from zipfile import ZipFile

from openpyxl import load_workbook
from openpyxl.utils import range_boundaries

MONTHS = "январь февраль март апрель май июнь июль август сентябрь октябрь ноябрь декабрь".split()
HEADERS = {"card_advance": "выплата аванса", "card_salary": "выплата зарплаты",
           "alimony": "исп лист", "other": "выплата в межрасчетный период",
           "total": "всего включено в ведомости"}


def _key(value):
    return " ".join(re.findall(r"[а-яa-z0-9-]+", str(value or "").casefold().replace("ё", "е")))


def _company(value):
    words = _key(value).split()
    if "ип" in words and len([w for w in words if w != "ип" and len(w) > 1]) == 1:
        return "ип " + next(w for w in words if w != "ип" and len(w) > 1)
    return " ".join(w for w in words if w != "ооо")


def _month(value):
    if isinstance(value, date):
        return value.strftime("%Y-%m")
    parts = _key(value).split()
    if len(parts) == 2 and parts[0] in MONTHS and re.fullmatch("20[0-9]{2}", parts[1]):
        return f"{parts[1]}-{MONTHS.index(parts[0])+1:02d}"
    raise ValueError("Не распознан месяц отчёта 1С")


def _amount(value):
    if value in ("", None):
        return 0
    if type(value) not in (int, float):
        raise ValueError("Формула или текст вместо выплаты")
    cents = Decimal(str(value)) * 100
    if not cents.is_finite() or not 0 <= cents <= 99999999900 or abs(cents - round(cents)) > Decimal("0.00001"):
        raise ValueError("Проверьте знак и копейки")
    return round(cents)


def _rows(content):
    if not isinstance(content, bytes) or not 0 < len(content) <= 4 * 1024 * 1024:
        raise ValueError("Выберите XLSX до 4 МБ")
    with ZipFile(BytesIO(content)) as package:
        names = package.namelist()
        if (len(names) > 256 or sum(i.file_size for i in package.infolist()) > 16 * 1024 * 1024
                or any("vbaproject" in n.lower() or n.startswith(("xl/embeddings/", "xl/activeX/")) for n in names)):
            raise ValueError("Нужна небольшая выгрузка XLSX без макросов и вложений")
        sheets = [n for n in names if re.fullmatch(r"xl/worksheets/[^/]+\.xml", n)]
        if len(sheets) != 1:
            raise ValueError("Выгрузите один лист анализа зарплаты")
        root = ElementTree.fromstring(package.read(sheets[0]))
        cells = len(root.findall(".//{*}c"))
        for area in root.findall(".//{*}mergeCell"):
            left, top, right, bottom = range_boundaries(area.attrib["ref"])
            cells += (right-left+1)*(bottom-top+1)
            if right > 160 or bottom > 5000 or cells > 150000:
                raise ValueError("Слишком большая область объединённых ячеек")
    book = load_workbook(BytesIO(content), data_only=False, keep_links=False)
    try:
        sheet = book.active
        if sheet.sheet_state != "visible" or sheet.max_row > 5000 or sheet.max_column > 160:
            raise ValueError("Проверьте размер и видимость листа")
        return [(sheet.row_dimensions[i].outlineLevel, row)
                for i, row in enumerate(sheet.values, 1)]
    finally:
        book.close()


def parse(content):
    try:
        rows = _rows(content)
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError("Не удалось прочитать XLSX из 1С") from exc
    employer = month = ""
    for index, (_, row) in enumerate(rows[:20]):
        first = _key(row[0])
        if first == "организация":
            employer = str(next((v for v in row[1:] if v), "")).strip()
        if first == "месяц":
            month = _month(next((v for v in row[1:] if v), ""))
        if first in ("подразделение", "сотрудник") and "выплата зарплаты" in map(_key, row):
            titles = list(map(_key, row))
            break
    else:
        raise ValueError("Нужен отчёт 1С «Анализ зарплаты по сотрудникам (помесячно)»")
    if not _company(employer) or not month or any(titles.count(h) > 1 for h in HEADERS.values()):
        raise ValueError("Неоднозначные колонки, организация или месяц отчёта")
    columns = {k: titles.index(h) for k, h in HEADERS.items() if h in titles}
    if not {"card_advance", "card_salary", "total"} <= columns.keys():
        raise ValueError("Не найдены колонки аванса, зарплаты или итога выплат")
    detail = rows[index+1:]
    depth = max((level for level, row in detail if row[0]), default=0)
    people, warnings = [], []
    for number, (level, row) in enumerate(detail, index+2):
        if _key(row[0]) in ("итого", "всего"):
            for kind, col in columns.items():
                if any(r["amounts"][kind] is None for r in people):
                    warnings.append(f"Не все суммы проверены: {HEADERS[kind]}")
                elif sum(r["amounts"][kind] for r in people) != _amount(row[col]):
                    if kind == "other":
                        warnings.append("Не сходится итог межрасчётных выплат, их нужно проверить отдельно")
                    else:
                        raise ValueError(f"Контрольный итог 1С не сходится: {HEADERS[kind]}")
            break
        if level != depth or _key(row[0]) in ("", "сотрудник"):
            continue
        amounts = {}
        reason = ""
        for kind, col in columns.items():
            try:
                amounts[kind] = _amount(row[col])
            except ValueError as exc:
                amounts[kind] = None
                reason = str(exc)
        if not reason and sum(v for k, v in amounts.items() if k not in ("total", "alimony")) != amounts["total"]:
            reason = "Выплаты не сходятся с итогом 1С"
        people.append(dict(row=number, name=str(row[0]).strip(), amounts=amounts, error=reason))
    else:
        raise ValueError("В отчёте нет строки «Итого» для проверки выплат")
    if not people:
        raise ValueError("В отчёте не найдены сотрудники")
    return dict(employer=employer, month=month, people=people, warnings=warnings)


def reconcile(conn, org, report, employees, include_writs):
    month = report["month"]
    first = date.fromisoformat(month + "-01")
    last = first.replace(day=calendar.monthrange(first.year, first.month)[1])
    employers = [r[0] for r in conn.execute("""SELECT id,name FROM shift_references
                 WHERE kind='organization' AND organization_id=? AND archived=0""", (org,))
                 if _company(r[1]) == _company(report["employer"])]
    if len(employers) != 1:
        raise ValueError("Организация 1С не найдена однозначно в справочнике работодателей")
    employed = {r[0] for r in conn.execute("""SELECT employee FROM shift_employment_periods
                WHERE employer_id=? AND hired_on<=? AND (dismissed_on='' OR dismissed_on>=?)""",
                (employers[0], str(last), str(first)))}
    names = defaultdict(list)
    for key, name in employees.items():
        names[_key(name)].append(key)
    existing = defaultdict(list)
    for key, kind, cents, basis in conn.execute("""
            SELECT employee,type_id,cents,basis FROM shift_pay_items i
            WHERE org=? AND since<=? AND (until_month='' OR until_month>=?)
            AND type_id IN ('card_advance','card_salary','alimony','advance')
            AND NOT EXISTS(SELECT 1 FROM shift_pay_stops WHERE item=i.id AND since<=?)""",
            (org, month, month, month)):
        existing[key, kind].append((cents, basis))
    counts = Counter(_key(r["name"]) for r in report["people"])
    rows = []
    for person in report["people"]:
        full = _key(person["name"])
        ids = names.get(full, [])
        employee = ids[0] if len(ids) == 1 else None
        issue = person["error"]
        if not issue and (len(full.split()) < 3 or min(map(len, full.split())) < 2 or counts[full] != 1 or len(ids) != 1):
            issue = "Проверьте ФИО и совпадения в справочнике"
        if not issue and employee not in employed:
            issue = "Нет периода работы у работодателя за месяц"
        basis = f'1С · {report["employer"]} · {month}'
        for kind in ("card_advance", "card_salary", "alimony", "other"):
            value = person["amounts"].get(kind)
            prior = existing[employee, kind]
            if kind not in person["amounts"] or (value == 0 and not any(b == basis for _, b in prior)):
                continue
            reason = issue
            if kind == "other":
                reason = "Межрасчётная выплата: сверить назначение"
            elif kind == "alimony" and not include_writs:
                reason = "Исполнительные листы не выбраны"
            elif not reason and prior:
                reason = "Уже учтено" if prior == [(value, basis)] else "Есть другая запись за месяц"
            elif not reason and kind == "card_advance" and any(v == value for v, _ in existing[employee, "advance"]):
                reason = "Проверьте совпадение с авансом наличными"
            rows.append(dict(row=person["row"], name=person["name"], employee=employee, kind=kind,
                             cents=value, basis=basis, reason=reason))
    return dict(month=month, employer=report["employer"], warnings=report["warnings"], rows=rows)
