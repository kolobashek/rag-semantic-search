from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from types import SimpleNamespace

import pytest
from openpyxl import load_workbook

from rag_catalog.core.waybill_registers import WaybillRegisters, register_key
from rag_catalog.core.work_shifts import WorkShiftJournal


@pytest.fixture
def app(tmp_path):
    directory = [{"id": "north", "name": "Север"}, {"id": "south", "name": "Юг"}]
    users = {}
    for name, role, org in (("dispatcher", "dispatcher", "north"), ("driver", "driver", "north"),
                            ("south-dispatcher", "dispatcher", "south"), ("south-driver", "driver", "south")):
        users[name] = dict(username=name, display_name=name.capitalize(), role=role, organization_roles={org: [role]},
                           status="active", organizations=directory)
    auth = SimpleNamespace(get_user_by_session=users.get, get_user=lambda username: users.get(username), list_users=lambda: list(users.values()),
                           list_employee_organizations=lambda: directory)
    journal = WorkShiftJournal(tmp_path / "journal.db", auth)
    return journal, WaybillRegisters(journal)


def shift(journal, *, day="2026-11-03", approved=True, partner="Заказчик", org="north", **extra):
    driver, manager = ("driver", "dispatcher") if org == "north" else ("south-driver", "south-dispatcher")
    data = dict(work_date=day, organization_id=org, organization="Север" if org == "north" else "Юг",
                workplace="Площадка", equipment="Трактор", shift_number=1, waybill_number="0010",
                hours=8.5, partner=partner, comment="НЕ ПЕЧАТАТЬ")
    data.update(extra)
    row = journal.save(driver, data)
    if approved:
        journal.transition(manager, row["id"], row["revision"], "approved")
    return row["id"]


ARGS = ("dispatcher", "north", "2026-11", "Заказчик")


def test_delivery_locks_sources_keeps_history_and_requires_explicit_correction(app):
    from rag_catalog.core.waybill_documents import WaybillDocuments

    j, registers = app
    sid = shift(j)
    other = shift(j, day="2026-11-04", partner="Другой")
    docs = WaybillDocuments(j)
    token = ARGS[0]
    key = docs.create_template(token, "north", "Маршрут", ["work_date"], ["Пункт"])
    form = docs.draft(token, sid, key)
    initial = registers.open(*ARGS)
    assert initial["delivery"] == "draft"
    with pytest.raises(ValueError, match="Сохраните"):
        registers.change_delivery(*ARGS, 0, "sent")
    registers.save(*ARGS, 0, initial["rows"])
    assert registers.change_delivery(*ARGS, 1, "sent")["delivery"] == "sent"
    row = j.get(token, sid)
    msg = f"смена №{sid} от 03.11.2026, путевой №0010.*Заказчик.*11.2026"
    assert docs.draft(token, sid, key)["register_locked"] == row["register_locked"]
    assert docs.preview(token, sid, key, {}, 0, form["shift_revision"]).startswith(b"PK")
    manual = next(k for k in form["values"] if k != "work_date")
    with pytest.raises(ValueError, match=msg):
        docs.preview(token, sid, key, {manual: "Правка"}, 0, form["shift_revision"])
    assert not docs.issued_templates(token, sid)
    with pytest.raises(ValueError, match=msg):
        docs.save(token, sid, key, {}, form["revision"], form["shift_revision"])
    with pytest.raises(ValueError, match=msg):
        j.transition_many(token, [(other, 2), (sid, row["revision"])], "draft", "Проверка")
    assert j.get(token, other)["status"] == "approved"
    with pytest.raises(ValueError, match="сдан"):
        with j._connection() as c:
            c.execute("UPDATE shifts SET work_minutes=10 WHERE id=?", (sid,))
    for fn in (registers.reconcile, registers.refresh):
        with pytest.raises(ValueError, match="сдан"):
            fn(*ARGS, 2)
    with pytest.raises(ValueError, match="сдан"):
        registers.save(*ARGS, 2, initial["rows"])
    with pytest.raises(PermissionError):
        registers.history("driver", *ARGS[1:])
    with pytest.raises(ValueError, match="причину"):
        registers.change_delivery(*ARGS, 2, "correction", "нет")
    with pytest.raises(ValueError, match="изменился"):
        registers.change_delivery(*ARGS, 1, "correction", "Уточнение заказчика")
    assert registers.change_delivery(*ARGS, 2, "correction", "Уточнение заказчика")["delivery"] == "correction"
    assert not j.get(token, sid).get("register_locked")
    another = shift(j, day="2026-11-05", approved=False)
    with pytest.raises(ValueError, match=f"не подтверждена смена №{another}"):
        registers.change_delivery(*ARGS, 3, "sent")
    j.transition(token, another, 1, "approved")
    with pytest.raises(ValueError, match="Сверьте"):
        registers.change_delivery(*ARGS, 3, "sent")
    updated = registers.reconcile(*ARGS, 3)
    assert len(updated["rows"]) == 2
    updated["rows"][0]["waybill_number"] = "Исправлено"
    registers.save(*ARGS, 4, updated["rows"])
    registers.change_delivery(*ARGS, 5, "sent")
    assert [r["action"] for r in registers.history(*ARGS)] == ["sent", "correction", "sent"]
    for rev, changed in ((2, False), (6, True)):
        sheet = load_workbook(BytesIO(registers.delivered_xlsx(*ARGS, rev))).active
        assert ("Исправлено" in {cell.value for r in sheet for cell in r}) == changed
    extra = shift(j, day="2026-11-07", approved=False)
    with pytest.raises(ValueError, match="уже сдан"):
        j.transition(token, extra, 1, "approved")
    shift(j, day="2026-11-08", hours=0, repair_hours=4)
    assert len(registers.open(*ARGS)["rows"]) == 2


def test_customer_register_labels_assignment_and_keeps_actual_worker_in_shift(app):
    j, registers = app
    assigned = j.save_employee("dispatcher", organization_id="north", offline=True, create=True, display_name="Назначенный")
    row = j.save("dispatcher", dict(organization_id="north", organization="Север", work_date="2026-11-03",
                 equipment="Машина", workplace="Участок", partner=ARGS[-1], hours=11, shift_number=1,
                 employee="driver", assigned_employee=assigned))
    assert registers.review(*ARGS)[0]["employee_name"] == "Назначенный"
    j.transition("dispatcher", row["id"], row["revision"], "approved")
    assert j.get("dispatcher", row["id"])["employee_name"] == "Driver"
    assert registers.open(*ARGS)["rows"][0]["employee_name"] == "Назначенный"
    sheet = load_workbook(BytesIO(registers.xlsx(*ARGS))).active
    cells = {c.value for r in sheet for c in r}
    assert {"Назначенный", "Водитель по назначению"} <= cells and "Driver" not in cells


@pytest.mark.parametrize("plate", ["A101", ""])
def test_customer_vehicle_and_registration_are_one_snapshot(app, plate):
    j, registers = app
    dispatch, org = ARGS[:2]
    machine = j.save_reference(dispatch, "equipment", "Фактическая", organization_id=org, registration_number="B202")
    other = j.save_reference(dispatch, "equipment", "По назначению", organization_id=org,
                             registration_number=plate, fleet_number="47")
    row = j.save(dispatch, dict(organization_id=org, organization="Север", work_date="2026-11-03",
                 equipment=machine, assigned_equipment=other, workplace="Участок", partner=ARGS[-1], hours=11,
                 shift_number=1, employee="driver"))
    assert registers.review(*ARGS)[0]["equipment"] == other
    j.transition(dispatch, row["id"], row["revision"], "approved")
    assert j.get(dispatch, row["id"])["equipment"] == machine
    item, = registers.open(*ARGS)["rows"]
    assert (item["equipment"], item["registration_number"], item["hours"]) == ("По назначению · борт 47", plate, 11)
    sheet = load_workbook(BytesIO(registers.xlsx(*ARGS))).active
    cells = {c.value for r in sheet for c in r}
    assert "По назначению · борт 47" in cells and "B202" not in cells
    assert not plate or plate in cells


def test_original_decimal_hours_are_only_used_for_the_matching_customer_row(app):
    journal, regs = app
    sid = shift(journal, hours=650 / 60)
    original = journal.get("dispatcher", sid)
    with journal._connection() as conn:
        conn.execute("INSERT INTO shift_register_sources VALUES (?,?,?,?,?)",
                     (sid, register_key(original), 1083, 263886, "28578.8538"))
    row, = regs.open(*ARGS)["rows"]
    assert row["hours"] == 10.83 and row["rate_with_vat"] == 2638.86
    assert journal.get("driver", sid)["work_minutes"] == 650
    assert not {"rate_kopecks", "rate_with_vat", "source_total"} & journal.get("driver", sid).keys()
    sheet = load_workbook(BytesIO(regs.xlsx(*ARGS))).active
    assert "ROUND(" not in sheet.cell(6, sheet.max_column).value
    with journal._connection() as conn:
        conn.execute("UPDATE shifts SET work_minutes=600,time_lines='[]' WHERE id=?", (sid,))
    changed, = regs.open(*ARGS)["rows"]
    assert changed["hours"] == 10 and changed["rate_with_vat"] is None


def test_tonnage_register_excludes_driver_trips_time_and_repairs(app):
    journal, regs = app
    data = dict(work_date="2026-11-09", employee="driver", organization_id="north", organization="Север",
                workplace="Склад", equipment="Грузовик", shift_number=1, partner="Заказчик", hours=0,
                trip_count=2, cargo=[dict(number="123", kg=35150, unloaded_kg=35450),
                                     dict(number="124", kg=36000, unloaded_kg=36200)])
    with pytest.raises(PermissionError):
        journal.save("driver", data)
    with pytest.raises(ValueError):
        journal.save("dispatcher", dict(data, cargo=data["cargo"][:1] * 2))
    row = journal.save("dispatcher", data)
    assert regs.review(*ARGS)[0]["tonnes"] == 71.15
    journal.transition("dispatcher", row["id"], 1, "approved")
    lines = regs.open(*ARGS)["rows"]
    assert lines[0]["tonnes"] == 71.15 and lines[0]["trips"] is None
    with pytest.raises(ValueError):
        regs.save(*ARGS, 0, [dict(lines[0], hours=2)])
    lines[0]["tonne_rate"] = "367,50"
    regs.save(*ARGS, 0, lines)
    sheet = load_workbook(BytesIO(regs.xlsx(*ARGS))).active
    cols = {cell.value: cell.column_letter for cell in sheet[5]}
    assert "Рейсы" not in cols and "Отработано, ч" not in cols
    assert sheet[cols["Груз, т"]+"6"].value == 71.15
    rate = cols["Тариф за тонну с НДС, руб."]+"6"
    assert sheet[rate].value == 367.5
    assert rate in sheet[cols["Стоимость с НДС, руб."]+"6"].value


def test_review_shows_unconfirmed_shifts_without_issuing_register(app):
    journal, registers = app
    sid = shift(journal, approved=False, hours=3, repair_hours=8)
    journal.transition("dispatcher", sid, journal.get("dispatcher", sid)["revision"], "draft")
    shift(journal, approved=False, org="south")
    shift(journal, day="2026-11-05", approved=False, hours=0, repair_hours=2)
    shift(journal, day="2026-12-01", approved=False)
    assert registers.overview(*ARGS[:3]) == {"Заказчик": dict(ready=False, pending=1, approved=0)}
    row, = registers.review(*ARGS)
    assert (row["id"], row["status"], row["work_minutes"]) == (sid, "draft", 180)
    assert "work_lines" not in row and "repair_minutes" not in row
    for token in ("driver", "south-dispatcher"):
        with pytest.raises(PermissionError):
            registers.review(token, *ARGS[1:])
        with pytest.raises(PermissionError):
            registers.overview(token, *ARGS[1:3])
    with pytest.raises(ValueError):
        registers.month_book(*ARGS[:3])
    with pytest.raises(ValueError):
        registers.open(*ARGS)
    shift(journal, day="2026-11-04")
    assert registers.overview(*ARGS[:3])["Заказчик"] == dict(ready=True, pending=1, approved=1)
    assert len(registers.review(*ARGS)) == 2
    assert len(registers.open(*ARGS)["rows"]) == 1


def test_internal_repair_is_not_billed_or_described_to_customer(app):
    journal, registers = app
    shift(journal, day="2026-11-19", hours=3, repair_hours=8, trip_count=7, comment="ремонт 8ч")
    shift(journal, day="2026-11-20", hours=0, repair_hours=6)
    row, = registers.open(*ARGS)["rows"]
    assert row["hours"] == 3 and not row["work"] and row["trips"] == 7
    person = journal.month_sheet("dispatcher", "2026-11")["driver"]
    assert person["approved"] == 3 * 60
    assert person["other"]["repair"]["approved"] == 14 * 60
    sheet = load_workbook(BytesIO(registers.xlsx(*ARGS))).active
    cells = [c.value for line in sheet for c in line]
    assert 3 in cells and "ремонт" not in str(cells).casefold()


def test_generation_includes_only_scoped_approved_vehicle_rows_and_excludes_private_pay(app):
    journal, registers = app
    source_id = shift(journal)
    shift(journal, org="south")
    shift(journal, day="2026-10-31")
    shift(journal, day="2026-12-01")
    shift(journal, day="2026-11-06", partner="Другой заказчик")
    shift(journal, day="2026-11-07", approved=False)
    shift(journal, day="2026-11-09", entry_type="attendance", waybill_number="", equipment="")
    # Existing journal stores payroll prices together with the public description and volume.
    with journal._connection() as conn:
        conn.execute("""UPDATE shifts SET work_lines='[{"work":"Вывоз","quantity":"3.0","unit":"trip",
            "rate_id":1,"kopecks":9912345,"amount":188888}]' WHERE id=?""", (source_id,))
    assert registers.partners(*ARGS[:3]) == ["Другой заказчик", "Заказчик"]
    current = registers.open(*ARGS)
    assert current["revision"] == 0
    assert current["organization"] == "Север"
    assert [r["shift_id"] for r in current["rows"]] == [source_id]
    assert current["rows"][0]["trips"] == 3
    assert current["rows"][0]["work"] == "Вывоз (3.0 ход.)"
    for private in ("НЕ ПЕЧАТАТЬ", "9912345", "188888"):
        assert private not in str(current)
    for token in ("driver", "south-dispatcher"):
        for call in (lambda: registers.partners(token, *ARGS[1:3]), lambda: registers.open(token, *ARGS[1:]),
                     lambda: registers.xlsx(token, *ARGS[1:]),
                     lambda: registers.save(token, *ARGS[1:], 0, current["rows"]),
                     lambda: registers.refresh(token, *ARGS[1:], 0)):
            with pytest.raises(PermissionError):
                call()


def test_snapshot_preserves_corrections_concurrent_save_and_refresh(app):
    journal, regs = app
    first = shift(journal)
    draft = regs.open(*ARGS)
    rows = draft["rows"]
    rows[0].update(waybill_number="0042", hours=7.5, rate_with_vat=0)
    def save():
        try:
            return regs.save(*ARGS, 0, rows)["revision"]
        except ValueError:
            return None
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [f.result() for f in [pool.submit(save), pool.submit(save)]]
    assert results.count(1) == results.count(None) == 1
    assert WaybillRegisters(WorkShiftJournal(journal.path, journal.auth)).open(*ARGS)["rows"][0]["hours"] == 7.5
    new = shift(journal, day="2026-11-29")
    assert len(regs.open(*ARGS)["rows"]) == 1
    out = regs.refresh(*ARGS, 1)
    assert [r["shift_id"] for r in out["rows"]] == [first, new]
    assert out["rows"][0]["waybill_number"] == "0042"
    assert out["rows"][0]["rate_with_vat"] == 0
    assert regs.refresh(*ARGS, 2)["revision"] == 2
    with pytest.raises(ValueError, match="изменился"):
        regs.xlsx(*ARGS, revision=1)
    for changed in ([], [rows[0], rows[0]], [dict(rows[0], shift_id=12345), out["rows"][1]]):
        with pytest.raises(ValueError):
            regs.save(*ARGS, 2, changed)
    with pytest.raises(ValueError):
        regs.save(*ARGS, 2, [dict(out["rows"][0], work_date="2026-12-01"), out["rows"][1]])


def test_export_has_numeric_dates_formulas_zero_blank_and_both_signature_lines(app):
    journal, regs = app
    shift(journal, waybill_number="=1+2")
    shift(journal, day="2026-11-10")
    rows = regs.open(*ARGS)["rows"]
    rows[0].update(rate_with_vat=4321.75, duty_hours=0, trips=2)
    regs.save(*ARGS, 0, rows)
    sheet = load_workbook(BytesIO(regs.xlsx(*ARGS, revision=1))).active
    cols = {cell.value: cell.column_letter for cell in sheet[5]}
    assert sheet[cols["Дата п/л"]+"6"].is_date
    code = sheet[cols["№ п/л"]+"6"]
    assert (code.value, code.data_type) == ("=1+2", "s")
    assert sheet[cols["Тариф за час с НДС, руб."]+"6"].value == 4321.75
    assert sheet[cols["Тариф за час с НДС, руб."]+"7"].value is None
    assert sheet[cols["Техдежурство, ч"]+"6"].value == 0
    amount = cols["Стоимость с НДС, руб."]
    assert sheet[amount+"6"].data_type == "f"
    assert "COUNTBLANK(" in sheet[amount+"8"].value
    assert sheet[cols["Отработано, ч"]+"8"].data_type == "f"
    assert str(sheet.print_area).endswith("$10")
    assert any("Исполнитель  _" in str(c.value) for c in sheet[10])
    assert any("Заказчик  _" in str(c.value) for c in sheet[10])
    assert sheet.page_setup.fitToWidth == 1
    assert sheet.page_margins.bottom - sheet.page_margins.footer >= 0.25


def test_changed_printed_form_invalidates_initial_snapshot_and_free_text_stays_optional(app):
    journal, regs = app
    shift_id = shift(journal)
    old = regs.open(*ARGS)
    with journal._connection() as conn:
        conn.execute("""INSERT INTO shift_waybill_documents VALUES(?, 'form:example', 1,
            '{"work_description":"Расчистка площадки","fuel_used":"11,5","trips":"два"}','dispatcher','')""", (shift_id,))
    with pytest.raises(ValueError, match="Исходные путевые"):
        regs.save(*ARGS, 0, old["rows"])
    current = regs.open(*ARGS)
    assert current["rows"][0]["work"] == "Расчистка площадки"
    assert current["rows"][0]["fuel_used"] == 11.5
    assert current["rows"][0]["trips"] is None
    regs.save(*ARGS, 0, current["rows"])


def test_subtotals_group_vehicles_and_bill_duty_hours_separately(app):
    journal, regs = app
    shift(journal, equipment="Экскаватор")
    shift(journal, day="2026-11-05", equipment="Самосвал")
    rows = regs.open(*ARGS)["rows"]
    rows[0].update(rate_with_vat=1200, duty_hours=2, duty_rate_with_vat=500)
    rows[1].update(rate_with_vat=1000)
    regs.save(*ARGS, 0, rows)
    sheet = load_workbook(BytesIO(regs.xlsx(*ARGS))).active
    cols = {cell.value: cell.column_letter for cell in sheet[5]}
    assert sheet["A7"].value.startswith("Итого по технике")
    assert sheet["A9"].value.startswith("Итого по технике")
    assert sheet["A10"].value == "Всего"
    duty = cols["Техдежурство с НДС, руб."]
    work = cols["Работа с НДС, руб."]
    total = cols["Стоимость с НДС, руб."]
    assert (cols["Тариф техдежурства за час с НДС, руб."]+"6") in sheet[duty+"6"].value
    assert work+"6" in sheet[total+"6"].value and duty+"6" in sheet[total+"6"].value
    assert 'SUMIF(A6:A9,">0"' in sheet[total+"10"].value


def test_month_book_preserves_snapshots_uses_live_unsaved_rows_and_isolates_organizations(app):
    journal, regs = app
    prefix = "Строительная транспортная компания"
    first, second = f"{prefix}/Север", f"{prefix}:Юг"
    shift(journal, partner=first)
    shift(journal, partner=second, day="2026-11-25")
    shift(journal, partner="History", day="2026-11-24")
    shift(journal, partner="'АО [А/Б]*?'", day="2026-11-23")
    shift(journal, org="south", partner="Чужой контрагент")
    shift(journal, day="2026-12-01", partner="Другой месяц")
    shift(journal, day="2026-11-27", partner="Черновик", approved=False)
    scope = ARGS[:3]
    edited = regs.open(*scope, first)["rows"]
    edited[0].update(waybill_number="Согласовано")
    regs.save(*scope, first, 0, edited)
    shift(journal, partner=first, day="2026-11-21", waybill_number="Новое")
    book = load_workbook(BytesIO(regs.month_book(*scope)))
    assert len(book.sheetnames) == 4
    assert len({s.casefold() for s in book.sheetnames}) == 4
    assert all(len(s.encode("utf-16-le")) <= 62 and not set(s) & set(r"\/:*?[]") for s in book.sheetnames)
    assert all(s.casefold() != "history" and not s.startswith("'") and not s.endswith("'") for s in book.sheetnames)
    by_partner = {sheet["A3"].value.removeprefix("Заказчик: "): sheet for sheet in book}
    assert set(by_partner) == {first, second, "History", "'АО [А/Б]*?'"}
    assert by_partner[first]["B6"].value == "Согласовано"
    assert by_partner[first]["A7"].value == "Всего"
    assert by_partner[second]["B6"].value == "0010"
    assert all(sheet["A2"].value == "Исполнитель: Север" for sheet in book)
    assert regs.open(*scope, second)["revision"] == 0
    with pytest.raises(PermissionError):
        regs.month_book("south-dispatcher", *scope[1:])
    with pytest.raises(ValueError):
        regs.month_book("dispatcher", "north", "2025-01")


@pytest.fixture
def two_issuers(app):
    journal, regs = app
    for name in ("Север", "Спецмаш"):
        journal.save_reference("dispatcher", "organization", name, organization_id="north")
    for ref in journal.references("dispatcher"):
        journal.save_employment("dispatcher", organization_id="north", employee="driver",
                                employer_id=ref["id"], hired_on="2026-01-01")
    journal.save_reference("dispatcher", "equipment", "Трактор", organization_id="north",
                           equipment_category="dozer", licence_kind="tractor", licence_mark="E")
    journal.set_categories("dispatcher", "north", "driver", ["dozer"], licences={
        "tractor": dict(marks=["E"], since="2026-01-01", until="2030-01-01")})
    return journal, regs


def test_month_book_separates_same_customer_by_issuer_and_filters_exports(two_issuers):
    journal, regs = two_issuers
    scope = ARGS[:3]
    shift(journal, waybill_number="С-01")
    shift(journal, day="2026-11-04", organization="Спецмаш", waybill_number="СМ-02")
    shift(journal, day="2026-11-05", organization="СПЕЦМАШ", waybill_number="СМ-03")
    shift(journal, day="2026-11-06", organization="Спецмаш", approved=False)
    shift(journal, org="south")
    for token in ("driver", "south-dispatcher"):
        with pytest.raises(PermissionError):
            regs.month_preview(token, *scope[1:])
        with pytest.raises(PermissionError):
            regs.month_book(token, *scope[1:], issuer="Спецмаш")
    with pytest.raises(ValueError, match="разных исполнителей"):
        regs.open(*ARGS)
    preview = regs.month_preview(*scope)
    assert [(doc["organization"], doc["partner"], doc["revision"], len(doc["rows"])) for doc in preview] == [
        ("Север", "Заказчик", 0, 1), ("Спецмаш", "Заказчик", 0, 2)]
    book = load_workbook(BytesIO(regs.month_book(*scope, expected=preview)))
    assert book.sheetnames == ["Север — Заказчик", "Спецмаш — Заказчик"]
    for sheet, doc in zip(book, preview):
        assert sheet["A2"].value == "Исполнитель: " + doc["organization"]
        assert sheet["A3"].value == "Заказчик: Заказчик"
        assert sheet.cell(6 + len(doc["rows"]), 1).value == "Всего"
    reversed_book = load_workbook(BytesIO(regs.month_book(*scope, expected=preview, indices=[1, 0])))
    assert reversed_book.sheetnames == book.sheetnames[::-1]
    filtered = load_workbook(BytesIO(regs.month_book(*scope, expected=preview, indices=[1])))
    assert filtered.sheetnames == ["Заказчик"]
    assert filtered.active["B6"].value == "СМ-02"
    for indices in ([], [-1], [True], [0, 0], [1]):
        with pytest.raises(ValueError, match="выбор реестров"):
            regs.month_book(*scope, issuer="спецмаш", expected=preview, indices=indices)
    with pytest.raises(ValueError, match="выбор реестров"):
        regs.month_book(*scope, indices=[0])
    selected = load_workbook(BytesIO(regs.month_book(*scope, issuer="спецмаш", expected=preview)))
    assert selected.sheetnames == ["Заказчик"]
    assert selected.active["B6"].value == "СМ-02"
    assert selected.active["B7"].value == "СМ-03"
    with pytest.raises(ValueError, match="нет реестров"):
        regs.month_book(*scope, issuer="Юг")


def test_month_preview_keeps_saved_issuer_and_rechecks_selected_rows(two_issuers):
    journal, regs = two_issuers
    scope = ARGS[:3]
    shift(journal)
    rows = regs.open(*ARGS)["rows"]
    rows[0]["waybill_number"] = "Исправлено"
    saved = regs.save(*ARGS, 0, rows)
    shift(journal, day="2026-11-04", waybill_number="Новая смена после сохранения")
    shift(journal, day="2026-11-05", organization="Спецмаш", waybill_number="СМ-01")
    preview = regs.month_preview(*scope)
    assert preview[0] == saved
    assert preview[1]["organization"] == "Спецмаш" and preview[1]["revision"] == 0
    assert preview[1]["rows"][0]["waybill_number"] == "СМ-01"
    shift(journal, day="2026-11-06", organization="Спецмаш", partner="Другой заказчик")
    for issuer in (None, "Спецмаш"):
        with pytest.raises(ValueError, match="Обновите"):
            regs.month_book(*scope, issuer=issuer, expected=preview)
    first = load_workbook(BytesIO(regs.month_book(*scope, issuer="Север", expected=preview)))
    assert first.sheetnames == ["Заказчик"]
    assert first.active["B6"].value == "Исправлено" and first.active["A7"].value == "Всего"
    regs.save(*ARGS, 1, [dict(rows[0], hours=1.5)])
    with pytest.raises(ValueError, match="Обновите"):
        regs.month_book(*scope, issuer="Север", expected=preview)
