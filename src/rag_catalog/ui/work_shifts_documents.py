"""Excel forms and monthly reconciliation registers in the shift journal."""

import asyncio
import base64
import json
from datetime import date, datetime
from pathlib import Path

from nicegui import run, ui

from rag_catalog.core.waybill_documents import WAYBILL_METRIC_FIELDS, WAYBILL_SHIFT_FIELDS, WaybillDocuments, print_pdf
from rag_catalog.core.waybill_registers import DELIVERY_LABELS, WaybillRegisters
from rag_catalog.core.work_shifts import STATUS_LABELS

from .list_table import ListTable
from .shift_comments import comment_button, show_comments
from .work_shifts_admin import event_signature, shift_signatures

XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _kind_label(key, title):
    if key == "truck_4p":
        return f"{title} · повременный, по часам"
    if key == "truck_4s":
        return f"{title} · сдельный, по ездкам и тоннам"
    return title


async def _deliver(workbook, name, preview):
    if not preview:
        ui.download(workbook, name + ".xlsx", media_type=XLSX)
        return
    preparing = ui.notification("Готовим версию для печати…", spinner=True, timeout=None)
    try:
        pdf = await run.io_bound(print_pdf, workbook)
        encoded = json.dumps(base64.b64encode(pdf).decode("ascii"))
        url = await ui.run_javascript(
            f"const bytes = Uint8Array.from(atob({encoded}), c => c.charCodeAt(0));"
            "return URL.createObjectURL(new Blob([bytes], {type: 'application/pdf'}))",
            timeout=15,
        )
    finally:
        preparing.dismiss()
    with ui.dialog() as dialog, ui.card().classes("w-full max-w-5xl"):
        ui.label(name).classes("text-lg font-semibold")
        frame = ui.element("iframe").classes("w-full").style("height: 62vh")
        frame.props.update({"src": url, "title": name})
        with ui.row():
            print_button = ui.button("Печать", icon="print")
            print_button.on("click", js_handler=f"() => document.getElementById('c{frame.id}').contentWindow.print()")
            ui.button("Скачать PDF", icon="download",
                      on_click=lambda: ui.download(pdf, name + ".pdf", media_type="application/pdf")).props("flat")
            ui.button("Закрыть", on_click=dialog.close).props("flat")
    dialog.on("hide", js_handler=f"() => URL.revokeObjectURL({json.dumps(url)})")
    dialog.on("hide", dialog.delete)
    dialog.open()


def _organization_selector(organizations):
    initial = next(iter(organizations)) if len(organizations) == 1 else None
    return ui.select(organizations, label="Организация журнала", value=initial).classes("w-full")


def _import_template(store, call, organization, added, report, record=None):
    content = b""

    async def upload(event):
        nonlocal content
        content = await event.file.read()
        if not name.value:
            name.set_value(Path(event.file.name).stem)
        save_button.enable()

    async def save():
        save_button.disable()
        try:
            template_id = await call(store.add_template, organization, name.value or "", content,
                                     replace=record["id"] if record else None)
            dialog.close()
            await added(template_id)
            ui.notify("Бланк добавлен", type="positive")
        except Exception as exc:
            report(exc)
        finally:
            save_button.enable()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg"):
        ui.label("Замена макета Excel" if record else "Импорт бланка Excel").classes("text-lg font-semibold")
        name = ui.input("Название бланка", value=record["name"] if record else "").classes("w-full")
        ui.label("Загрузите XLSX с одним листом и настройте в Excel область печати. "
                 "В ячейках можно использовать маркеры. Например, {{маршрут}} добавит поле для ручного ввода.")
        with ui.expansion("Поля из карточки смены").classes("w-full"):
            for key, label in WAYBILL_SHIFT_FIELDS.items():
                ui.label(f"{label} — {{{{{key}}}}}")
        ui.upload(label="Выбрать книгу Excel", auto_upload=True, max_file_size=4 * 1024 * 1024,
                  on_rejected=lambda: ui.notify("Выберите файл .xlsx до 4 МБ", type="warning"),
                  on_upload=upload).props('accept=".xlsx"').classes("w-full")
        with ui.row():
            save_button = ui.button("Сохранить макет" if record else "Добавить бланк", on_click=save)
            save_button.disable()
            ui.button("Отмена", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()


def _excel_actions(store, call, organization, record, added, report):
    async def download():
        try:
            workbook = await call(store.editable_template, organization, record["id"])
            await _deliver(workbook, record["name"] + " — макет", False)
        except Exception as exc:
            report(exc)

    with ui.row():
        ui.button("Скачать макет с полями", icon="download", on_click=download).props("flat")
        ui.button("Заменить из Excel", icon="upload_file",
                  on_click=lambda: _import_template(store, call, organization, added, report, record)).props("flat")


def _copy_name(save):
    async def create():
        button.disable()
        try:
            if await save(copy_name=name.value or ""):
                dialog.close()
        finally:
            button.enable()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-sm"):
        ui.label("Новый вид путевого листа").classes("text-lg font-semibold")
        name = ui.input("Название нового вида").classes("w-full")
        with ui.row():
            button = ui.button("Сохранить новый вид", on_click=create)
            ui.button("Отмена", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()


def _create_template(store, call, organization, added, report, record=None):
    old = record["fields"] if record else {}

    async def finished(key):
        dialog.close()
        await added(key)

    async def act(preview=False, copy_name=None):
        submit.disable()
        try:
            extra = [label.strip() for label in (manual.value or "").splitlines() if label.strip()]
            version = {"replace": record["id"]} if record else {}
            if copy_name is not None:
                version = {"copy_from": record["id"]}
            title = (name.value or "") if copy_name is None else copy_name
            result = await call(store.preview_builder if preview else store.create_template, organization,
                                title, fields.value or [], extra, metric_fields=metrics.value or [], **version)
            if preview:
                await _deliver(result, name.value or "Бланк", True)
            else:
                await finished(result)
                ui.notify("Макет сохранён", type="positive")
            return True
        except Exception as exc:
            report(exc)
        finally:
            submit.enable()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg"):
        ui.label("Редактирование макета" if record else "Создание бланка").classes("text-lg font-semibold")
        name = ui.input("Название бланка", value=record["name"] if record else "").classes("w-full")
        checked = old if record else ("waybill_number", "work_date", "employee_name", "equipment")
        fields = ui.select(WAYBILL_SHIFT_FIELDS, label="Поля из смены", multiple=True,
                           value=[k for k in checked if k in WAYBILL_SHIFT_FIELDS]).classes("w-full").props("use-chips clearable")
        metrics = ui.select(WAYBILL_METRIC_FIELDS, label="Показатели работы техники", multiple=True,
                            value=[k for k in old if k in WAYBILL_METRIC_FIELDS]).classes("w-full").props("use-chips clearable")
        extra = "\n".join(v for k, v in old.items() if k not in WAYBILL_SHIFT_FIELDS and k not in WAYBILL_METRIC_FIELDS)
        manual = ui.textarea("Поля для ручного ввода", value=extra).classes("w-full").props("rows=3")
        ui.label("Введите каждое название на отдельной строке.").classes("text-sm")
        if record:
            _excel_actions(store, call, organization, record, finished, report)
        with ui.row():
            submit = ui.button("Сохранить макет" if record else "Создать бланк", icon="save" if record else "add",
                               on_click=lambda: act())
            if record:
                ui.button("Сохранить как новый вид", icon="file_copy", on_click=lambda: _copy_name(act)).props("flat")
            ui.button("Предпросмотр макета", icon="visibility", on_click=lambda: act(True)).props("flat")
            ui.button("Отмена", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()


def _edit_layout(store, call, organization, record, added, report):
    if record["builder"]:
        _create_template(store, call, organization, added, report, record)
        return
    cells = record["cells"]
    changes = {}
    active = None

    def remember():
        if active:
            value = entry.value or ""
            if value == cells.get(active, ""):
                changes.pop(active, None)
            else:
                changes[active] = value

    def select():
        nonlocal active
        remember()
        active = (address.value or "").strip().upper()
        entry.set_value(changes.get(active, cells.get(active, "")))

    async def finished(key):
        dialog.close()
        await added(key)

    async def act(preview=False, copy_name=None):
        remember()
        try:
            if preview:
                workbook = await call(store.preview_cells, organization, record["id"], changes)
                await _deliver(workbook, record["name"], True)
            else:
                key = await call(store.revise_cells, organization, record["id"], changes, copy_name=copy_name)
                await finished(key)
                ui.notify("Макет сохранён", type="positive")
            return True
        except Exception as exc:
            report(exc)

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-xl"):
        ui.label(f"Редактирование макета · {record['name']}").classes("text-lg font-semibold")
        ui.label("Выберите ячейку по подписи или введите адрес и нажмите Enter. Маркеры в двойных фигурных скобках подставляют данные.")
        options = {a: f"{a} — {value[:75]}" for a, value in cells.items()}
        address = ui.select(options, with_input=True, new_value_mode="add-unique", key_generator=str,
                            label="Ячейка макета").classes("w-full")
        entry = ui.textarea("Содержимое ячейки").classes("w-full").props("rows=3")
        entry.bind_enabled_from(address, "value", backward=bool)
        address.on_value_change(select)
        with ui.expansion("Поля автозаполнения").classes("w-full"):
            for key, label in {**WAYBILL_SHIFT_FIELDS, **WAYBILL_METRIC_FIELDS}.items():
                ui.label(f"{label} — {{{{{key}}}}}")
        _excel_actions(store, call, organization, record, finished, report)
        with ui.row():
            ui.button("Сохранить макет", icon="save", on_click=lambda: act())
            ui.button("Сохранить как новый вид", icon="file_copy", on_click=lambda: _copy_name(act)).props("flat")
            ui.button("Предпросмотр макета", icon="visibility", on_click=lambda: act(True)).props("flat")
            ui.button("Отмена", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()


async def show_waybill_library(journal, call, managed_orgs, report):
    try:
        organizations = await call(journal.organizations)
        store = await run.io_bound(WaybillDocuments, journal)
    except Exception as exc:
        report(exc)
        return

    async def refresh(preferred=None):
        scope = organization.value
        template.set_options({}, value=None)
        manage.set_visibility(scope in managed_orgs)
        book.set_enabled(bool(scope))
        try:
            options = await call(store.templates, scope) if scope else {}
            if organization.value == scope:
                labels = {key: _kind_label(key, title) for key, title in options.items()}
                template.set_options(labels, value=preferred if preferred in options else next(iter(options), None))
        except Exception as exc:
            report(exc)

    async def download_book():
        try:
            workbook = await call(store.book, organization.value)
            await _deliver(workbook, "Бланки путевых листов", False)
        except Exception as exc:
            report(exc)

    async def edit():
        scope, choice = organization.value, template.value
        try:
            record = await call(store.template_editor, scope, choice)
            _edit_layout(store, call, scope, record, refresh, report)
        except Exception as exc:
            report(exc)

    async def describe():
        scope, choice = organization.value, template.value
        usage.set_text("")
        if choice and scope:
            try:
                description = await call(store.usage, scope, choice)
                if (scope, choice) == (organization.value, template.value):
                    usage.set_text(description)
            except Exception as exc:
                report(exc)

    async def blank(preview):
        scope, choice = organization.value, template.value
        if choice is None:
            return
        label = template.options[choice]
        try:
            workbook = await call(store.blank, scope, choice)
            await _deliver(workbook, label, preview)
        except Exception as exc:
            report(exc)

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-xl"):
        with ui.row().classes("rag-page-heading"):
            ui.label("Бланки путевых листов").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        organization = _organization_selector(organizations)
        template = ui.select({}, label="Бланк").classes("w-full")
        usage = ui.label().classes("text-sm")
        template.on_value_change(describe)
        with ui.row():
            for label, icon, preview in (("Скачать чистый бланк", "download", False), ("Печать бланка", "print", True)):
                button = ui.button(label, icon=icon, on_click=lambda p=preview: blank(p))
                button.bind_enabled_from(template, "value", backward=lambda v: v is not None)
        with ui.row() as manage:
            ui.button("Изменить макет", icon="edit", on_click=edit).props("flat").bind_enabled_from(
                template, "value", backward=bool)
            ui.button("Создать бланк", icon="add",
                      on_click=lambda: _create_template(store, call, organization.value, refresh, report)).props("flat")
            ui.button("Импорт из Excel", icon="upload_file",
                      on_click=lambda: _import_template(store, call, organization.value, refresh, report)).props("flat")
        with ui.row():
            book = ui.button("Книга всех бланков", icon="library_books", on_click=download_book).props("flat")
        organization.on_value_change(lambda: refresh())
    dialog.open()
    await refresh()


def _waybill_context(shift):
    day = date.fromisoformat(shift["work_date"]).strftime("%d.%m.%Y")
    driver = shift["employee_name"] or "Исполнитель не указан"
    return (f"{day} · {driver}\n"
            f"{shift['equipment']} · {shift['partner'] or 'Без контрагента'}")


async def show_shift_waybill(journal, call, shift, edit_shift, manager, refresh_journal, report,
                             *, return_label="В журнал"):
    scope = shift["organization_id"]
    try:
        store = await run.io_bound(WaybillDocuments, journal)
        events = await call(journal.history, shift["id"])
        options = await call(store.templates, scope, shift["id"])
        issued = await call(store.issued_templates, shift["id"])
        preferred = await call(store.preference, shift["id"])
        current_options = await call(store.templates, scope) if manager and issued else options
    except Exception as exc:
        report(exc)
        return

    def mark_saved(keys):
        return {key: _kind_label(key, label) + (" (сохранён)" if key in keys else "") for key, label in options.items()}

    def preference_controls():
        if manager:
            remember.set_text("Запомнить для техники и контрагента" if shift["partner"] else "Запомнить для техники без контрагента")
            remember.set_enabled(template.value in current_options and template.value != preferred)
            clear.set_visibility(bool(preferred))

    def show_authors():
        authors.clear()
        with authors:
            ui.label(shift_signatures(events)).classes("text-sm whitespace-pre-line break-words")
            for event in reversed(events):
                if template.value and event["waybill_template"] == template.value:
                    ui.label(event["reason"] + " · " + event_signature(event)).classes("text-sm break-words")

    async def selection_changed():
        key = template.value
        show_authors()
        preference_controls()
        usage.set_text("Выберите бланк для этой смены." if options and key is None else "")
        if key:
            try:
                description = await call(store.usage, scope, key)
                if key == template.value:
                    usage.set_text(description)
            except Exception as exc:
                report(exc)

    async def set_preference(reset=False):
        nonlocal preferred
        if not reset and template.value not in current_options:
            return
        try:
            key = None if reset else template.value
            await call(store.set_preference, shift["id"], key, expected_pair=(shift["equipment"], shift["partner"]))
            preferred = key
            preference_controls()
            ui.notify("Выбор по умолчанию сброшен" if reset else "Выбор бланка сохранён", type="positive")
        except Exception as exc:
            report(exc)

    async def edit_requisites(revision):
        nonlocal preferred
        saved = await edit_shift(shift_id=shift["id"], expected_revision=revision)
        if saved:
            shift.update(saved)
            context.set_text(_waybill_context(shift))
            events[:] = await call(journal.history, shift["id"])
            show_authors()
            if manager:
                try:
                    preferred = await call(store.preference, shift["id"])
                    preference_controls()
                except Exception as exc:
                    report(exc)
        return saved

    async def after_save():
        await refresh_journal()
        events[:] = await call(journal.history, shift["id"])
        show_authors()
        saved = await call(store.issued_templates, shift["id"])
        template.set_options(mark_saved(saved), value=template.value)

    async def waybill_comments():
        key = template.value
        if key in options:
            await show_comments(journal, call, report, scope, "waybill", (shift["id"], key),
                                f"Путевой лист · смена №{shift['id']} · {options[key]}")

    async def open_editor():
        key = template.value
        if key is None:
            return
        try:
            labels = await call(store.fields, scope, key)
            draft = await call(store.draft, shift["id"], key)
            _waybill_editor(store, call, shift, key, options[key], labels, draft, edit_requisites, after_save,
                            report, dialog.close, return_label, comment_org=scope if manager else None)
        except Exception as exc:
            report(exc)

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg gap-3"):
        ui.label(f"Путевой лист · смена №{shift['id']}").classes("text-lg font-semibold")
        context = ui.label(_waybill_context(shift)).classes("whitespace-pre-line break-words w-full")
        recent = next((key for key in issued if key in options), None)
        if recent is None:
            recent = preferred if preferred in options else None
        if recent is None and len(options) == 1:
            recent = next(iter(options))
        template = ui.select(mark_saved(issued), label="Бланк", value=recent).props("outlined dense").classes("w-full")
        usage = ui.label().classes("text-sm").props("role=status")
        if manager:
            with ui.row().classes("gap-2"):
                remember = ui.button(on_click=lambda: set_preference()).props("outline no-caps")
                clear = ui.button("Сбросить выбор по умолчанию", on_click=lambda: set_preference(True)).props("flat no-caps")
        with ui.expansion("Автор и история изменений", icon="history").classes("w-full").props("dense"):
            authors = ui.column().classes("w-full gap-1")
        template.on_value_change(selection_changed)
        if not options:
            ui.label("Добавьте форму в разделе «Бланки путевых листов».")
        with ui.row().classes("gap-2"):
            open_button = ui.button("Открыть бланк", on_click=open_editor).props("no-caps")
            open_button.bind_enabled_from(template, "value", backward=bool)
            if manager and options:
                comments = ui.button("Комментарии", icon="forum", on_click=waybill_comments).props("flat no-caps")
                comments.bind_enabled_from(template, "value", backward=bool)
            ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
    dialog.on("hide", dialog.delete)
    dialog.open()
    await selection_changed()


def _waybill_editor(store, call, shift, key, title, labels, draft, edit_requisites, refresh_journal, report,
                    close_choice, return_label, *, comment_org=None):
    shift_id = shift["id"]
    manual = {}
    fields = {}
    lock = asyncio.Lock()
    locked = draft.get("register_locked", False)

    def set_busy(active):
        progress.set_visibility(active)
        for control in actions:
            control.set_enabled(not active)
        dialog.props["persistent"] = active or has_changes()

    def has_changes():
        return any((field.value or "") != draft["values"].get(k, "") for k, field in manual.items())

    def manual_changed():
        dirty = has_changes()
        dialog.props["persistent"] = dirty or lock.locked()
        status = f"Версия {draft['revision']}" if draft["revision"] else "Новый бланк"
        saved_status.set_text("Есть несохранённые изменения" if dirty else status)

    async def leave(*, change_template=False):
        if lock.locked():
            return
        if has_changes():
            with ui.dialog() as prompt, ui.card():
                ui.label("Закрыть бланк без сохранения изменений?").classes("font-semibold")
                with ui.row():
                    ui.button("Продолжить ввод", on_click=lambda: prompt.submit(False)).props("no-caps")
                    ui.button("Не сохранять", on_click=lambda: prompt.submit(True)).props("flat no-caps")
            prompt.on("hide", prompt.delete)
            if not await prompt:
                return
        dialog.close()
        if not change_template:
            close_choice()

    async def edit_record():
        nonlocal draft
        if lock.locked():
            return
        await lock.acquire()
        set_busy(True)
        try:
            saved = await edit_requisites(draft["shift_revision"])
            if saved is None:
                return
            context.set_text(_waybill_context(shift))
            latest = await call(store.draft, shift_id, key)
            if latest["revision"] != draft["revision"] or latest["shift_revision"] != saved["revision"]:
                raise ValueError("Документ уже изменился. Откройте его заново.")
            for name, field in fields.items():
                if name not in manual or (field.value or "") == draft["values"].get(name, ""):
                    field.set_value(latest["values"].get(name, ""))
            draft = latest
            manual_changed()
        except Exception as exc:
            report(exc)
        finally:
            lock.release()
            set_busy(False)

    async def act(output=None):
        nonlocal draft
        # A download can arrive just after Save, before disabled buttons reach the browser.
        await lock.acquire()
        set_busy(True)
        try:
            values = {k: field.value or "" for k, field in manual.items()}
            if output == "preview" or (locked and not draft["revision"] and output):
                workbook = await call(store.preview, shift_id, key, values, draft["revision"], draft["shift_revision"])
                await _deliver(workbook, f"{title} — смена {shift_id}", output != "excel")
                return
            if not locked and (not draft["revision"] or has_changes()):
                draft = await call(store.save, shift_id, key, values, draft["revision"], draft["shift_revision"])
                saved_status.set_text(f"Сохранено · версия {draft['revision']}")
                await refresh_journal()
            if output:
                workbook = await call(store.export, shift_id, key, draft["revision"], draft["shift_revision"])
                await _deliver(workbook, f"{title} — смена {shift_id}", output == "print")
            else:
                ui.notify("Путевой лист сохранён", type="positive")
        except Exception as exc:
            report(exc)
        finally:
            lock.release()
            set_busy(False)

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-2xl gap-2"):
        ui.label(f"{title} · смена №{shift_id}").classes("text-lg font-semibold")
        context = ui.label(_waybill_context(shift)).classes("text-sm whitespace-pre-line break-words w-full")
        with ui.row().classes("w-full items-center gap-2"):
            actions = []
            if locked:
                ui.label(locked).classes("text-sm break-words")
            else:
                actions.append(ui.button("Изменить данные смены", icon="edit", on_click=edit_record).props("flat"))
            if comment_org:
                comment_button(store.journal, call, report, comment_org, "waybill", (shift_id, key),
                               f"Путевой лист · смена №{shift_id} · {title}")
            blank = "По данным смены, отдельный бланк не сохранён" if locked else "Новый бланк"
            saved_status = ui.label(f"Версия {draft['revision']}" if draft["revision"] else blank).props("role=status")
        progress = ui.linear_progress().props("indeterminate")
        progress.set_visibility(False)
        with ui.element("div").classes("grid grid-cols-1 sm:grid-cols-2 gap-2 w-full overflow-auto").style("max-height: 52vh"):
            for k, label in labels.items():
                field = ui.input(label, value=draft["values"].get(k, "")).classes("w-full")
                fields[k] = field
                if locked:
                    field.props("readonly")
                elif k in WAYBILL_SHIFT_FIELDS:
                    field.props("readonly")
                    with field.add_slot("append"):
                        edit_button = ui.button(icon="edit", on_click=edit_record).props("flat dense round")
                        edit_button.props["aria-label"] = f"Изменить в смене · {label}"
                        edit_button.tooltip("Изменить в карточке смены")
                        actions.append(edit_button)
                else:
                    manual[k] = field
                    field.on_value_change(manual_changed)
        with ui.row().classes("gap-2"):
            if not locked:
                actions.append(ui.button("Сохранить", icon="save", on_click=lambda: act()))
            actions.extend([
                ui.button("Предпросмотр", icon="visibility", on_click=lambda: act("preview")).props("flat"),
                ui.button("Скачать Excel", icon="download", on_click=lambda: act("excel")).props("flat"),
                ui.button("Печать" if locked else "Сохранить и распечатать", icon="print", on_click=lambda: act("print")).props("flat"),
                ui.button("Сменить бланк", on_click=lambda: leave(change_template=True)).props("outline no-caps"),
                ui.button(return_label, icon="arrow_back", on_click=leave).props("flat no-caps"),
            ])
    dialog.on("hide", dialog.delete)
    dialog.open()


REGISTER_FIELDS = {
    "work_date": "Дата", "waybill_number": "Путевой лист", "shift_number": "Смена",
    "equipment": "Техника по назначению", "registration_number": "Госномер", "employee_name": "Водитель по назначению",
    "hours": "Отработано, ч", "workplace": "Объект", "work": "Описание работ",
    "duty_hours": "Техдежурство, ч", "trips": "Рейсы", "fuel_used": "Расход топлива, л",
    "fuel_filled": "Заправка, л", "rate_with_vat": "Договорный тариф за час с НДС, ₽",
    "duty_rate_with_vat": "Тариф техдежурства за час с НДС, ₽",
    "tonnes": "Груз, т", "tonne_rate": "Тариф за тонну с НДС, ₽",
}


async def show_waybill_registers(journal, call, managed_orgs, report, edit_shift, refresh_journal, initial_month):
    try:
        store = await run.io_bound(WaybillRegisters, journal)
    except Exception as exc:
        report(exc)
        return

    overview = {}

    def update_actions():
        info = overview.get(partner.value)
        comments.set_enabled(bool(info))
        button.set_enabled(bool(info and info["ready"]))
        review_button.set_enabled(bool(info and (info["approved"] or info["pending"])))
        if info:
            status.set_text(DELIVERY_LABELS[info.get("delivery", "draft")] + " · "
                            + f'Подтверждено: {info["approved"]} · Без подтверждения: {info["pending"]}'
                            + (" · В итоговый реестр входят только подтверждённые смены." if info["pending"] else ""))
        elif overview:
            status.set_text("Выберите контрагента.")

    async def refresh():
        nonlocal overview
        scope, period = organization.value, month.value
        previous = partner.value
        overview = {}
        partner.set_options([], value=None)
        partner.disable()
        update_actions()
        month_book.disable()
        status.set_text("Выберите организацию и месяц.")
        if not scope or not period:
            return
        status.set_text("Загрузка смен…")
        try:
            result = await call(store.overview, scope, period)
            if (scope, period) != (organization.value, month.value):
                return
            overview = result
            options = list(result)
            selected = previous if previous in options else options[0] if len(options) == 1 else None
            partner.set_options(options, value=selected)
            partner.set_enabled(bool(options))
            month_book.set_enabled(any(info["ready"] for info in overview.values()))
            update_actions()
            if not options:
                status.set_text("За этот месяц нет реестров или смен с контрагентом и рабочими часами техники.")
        except Exception as exc:
            status.set_text("Не удалось загрузить список смен.")
            report(exc)

    async def preview_month():
        if organization.value and month.value:
            await _month_book_preview(store, call, organization.value, month.value, report)

    async def register_comments():
        if partner.value in overview:
            await show_comments(journal, call, report, organization.value, "register", (month.value, partner.value),
                                f"Реестр · {month.value} · {partner.value}")

    async def open_register():
        args = (organization.value, month.value, partner.value)
        if not all(args):
            return
        try:
            document = await call(store.open, *args)
            _register_editor(store, call, args, document, report, refresh)
        except Exception as exc:
            report(exc)

    async def review():
        args = (organization.value, month.value, partner.value)
        if all(args):
            await _review_shifts(journal, store, call, args, edit_shift, refresh_journal, refresh, report)

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg").style("background:var(--rag-surface-strong)"):
        with ui.row().classes("rag-page-heading"):
            ui.label("Реестры путевых листов").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        organization = _organization_selector(managed_orgs)
        organization.set_visibility(len(managed_orgs) > 1)
        month = ui.input("Месяц", value=initial_month or date.today().strftime("%Y-%m")).props("type=month")
        month_book = ui.button("Книга реестров за месяц", icon="library_books",
                               on_click=preview_month).props("outline no-caps")
        ui.separator()
        partner = ui.select([], label="Контрагент", with_input=True).classes("w-full")
        status = ui.label().props("role=status")
        with ui.row():
            review_button = ui.button("Проверить смены", icon="fact_check", on_click=review)
            comments = ui.button("Комментарии", icon="forum", on_click=register_comments).props("flat no-caps")
            button = ui.button("Открыть реестр", on_click=open_register)
        organization.on_value_change(refresh)
        month.on_value_change(refresh)
        partner.on_value_change(update_actions)
    dialog.open()
    await refresh()


def _show_register_rows(doc):
    rows = doc["rows"]
    fields = ["work_date", "waybill_number", "shift_number", "equipment", "registration_number",
              "employee_name", "workplace", "work", "hours", "duty_hours", "tonnes", "trips",
              "fuel_used", "fuel_filled", "rate_with_vat", "duty_rate_with_vat", "tonne_rate"]
    columns = [dict(name=k, field=k, label=REGISTER_FIELDS[k], align="left")
               for k in fields if any(r.get(k) not in (None, "") for r in rows)]
    with ui.dialog() as detail, ui.card().classes("w-full max-w-7xl").style("background:var(--rag-surface-strong)"):
        with ui.row().classes("rag-page-heading"):
            ui.label(f'{doc["organization"]} · {doc["partner"]} · {doc["month"]}').classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=detail.close).props("flat no-caps")
        _register_table(rows, columns)
    detail.on("hide", detail.delete)
    detail.open()


async def _month_book_preview(store, call, scope, period, report):
    documents = []
    busy = False

    def show_rows():
        rows = []
        for i, doc in enumerate(documents):
            if issuer.value and doc["organization"].casefold() != issuer.value.casefold():
                continue
            lines = doc["rows"]
            rows.append(dict(id=i, position=len(rows), organization=doc["organization"], partner=doc["partner"], count=len(lines),
                             hours=round(sum(r.get("hours") or 0 for r in lines), 3),
                             tonnes=round(sum(r.get("tonnes") or 0 for r in lines), 3) or "—",
                             source=DELIVERY_LABELS[doc["delivery"]] if doc["revision"] else "Подтверждённые смены"))
        table.update_rows(rows)
        update_summary()

    def update_summary():
        rows = table.filtered_rows
        summary.set_text(f'Исполнителей: {len({r["organization"].casefold() for r in rows})} · '
                         f'Реестров: {len(rows)} · Смен: {sum(r["count"] for r in rows)}')
        download.set_enabled(bool(rows) and not busy)

    def show_details():
        if not busy and table.selected:
            _show_register_rows(documents[table.selected[0]["id"]])

    async def load_or_download(export=False):
        nonlocal busy, documents
        if busy:
            return
        busy = True
        for control in (issuer, download, reload_button):
            control.disable()
        progress.set_visibility(True)
        try:
            if export:
                chosen = issuer.value or None
                indices = [r["position"] for r in table.filtered_rows]
                content = await call(store.month_book, scope, period, issuer=chosen, expected=documents, indices=indices)
                if not dialog.is_deleted:
                    await _deliver(content, f"Реестры — {chosen or 'Все исполнители'} — {period}", False)
            else:
                result = await call(store.month_preview, scope, period)
                if dialog.is_deleted:
                    return
                documents = result
                names = {doc["organization"].casefold(): doc["organization"] for doc in documents}
                if issuer.value:
                    names.setdefault(issuer.value.casefold(), issuer.value)
                selected = names.get((issuer.value or "").casefold(), "")
                issuer.set_options({"": "Все исполнители", **{v: v for v in names.values()}}, value=selected)
                show_rows()
        except Exception as exc:
            if not dialog.is_deleted:
                report(exc)
                if not documents:
                    summary.set_text("Не удалось загрузить книгу. Нажмите «Обновить».")
        finally:
            busy = False
            if not dialog.is_deleted:
                progress.set_visibility(False)
                reload_button.enable()
                issuer.set_enabled(bool(documents))
                download.set_enabled(bool(table.filtered_rows))

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-6xl").style("background:var(--rag-surface-strong)"):
        with ui.row().classes("rag-page-heading"):
            ui.label(f"Книга реестров · {period}").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                reload_button = ui.button("Обновить", icon="refresh", on_click=lambda: load_or_download()).props("flat no-caps")
                download = ui.button("Скачать Excel", icon="download", on_click=lambda: load_or_download(True)).props("no-caps")
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        with ui.row().classes("rag-page-tools"):
            issuer = ui.select({"": "Все исполнители"}, value="", label="Исполнитель",
                               on_change=show_rows).classes("grow min-w-0").props("outlined dense")
        summary = ui.label("Загрузка реестров…").props("role=status")
        progress = ui.linear_progress(show_value=False).props("indeterminate").classes("w-full")
        columns = [dict(name=k, field=k, label=label, align="right" if k in {"count", "hours", "tonnes"} else "left")
                   for k, label in (("organization", "Исполнитель"), ("partner", "Контрагент"), ("count", "Смен"),
                                    ("hours", "Работа, ч"), ("tonnes", "Груз, т"), ("source", "Источник"))]
        table = ListTable(columns=columns, rows=[], row_key="id", selection="single", pagination=15).classes("w-full").props(
            'flat bordered wrap-cells no-data-label="Нет реестров для выбранного исполнителя и месяца"')
        table.on_filter_change(update_summary)
        with table.selection_bar():
            ui.button("Состав", icon="list_alt", on_click=show_details).props("no-caps")
        table.on_edit(show_details)
        ui.label("В Excel попадут все реестры по выбранным фильтрам, со всех страниц. Для каждой пары исполнителя "
                 "и контрагента создаётся отдельный лист.").classes("rag-meta")
    dialog.on("hide", dialog.delete)
    dialog.open()
    await load_or_download()


async def _review_shifts(journal, store, call, args, edit_shift, refresh_journal, refresh_options, report):
    async def reload_rows():
        records = await call(store.review, *args)
        table.update_rows([dict(r, hours=round(r["work_minutes"] / 60, 2), status_label=STATUS_LABELS[r["status"]],
                           other_label="; ".join(f"{k}: {v/60:g} ч" for k,v in r["other_time"].items()))
                           for r in records])
        update_summary()

    def update_summary():
        records = table.filtered_rows
        total = sum(r["work_minutes"] for r in records)
        extra = {}
        for r in records:
            for label, minutes in r["other_time"].items():
                extra[label] = extra.get(label, 0) + minutes
        detail = "".join(f"{k}: {v/60:g} ч · " for k,v in extra.items())
        tonnes = sum(r.get("tonnes", 0) for r in records)
        if tonnes:
            detail += f"Груз: {round(tonnes, 3)} т · "
        summary.set_text(f"Смен: {len(records)} · Заказчику: {total / 60:g} ч работы · {detail}"
                         f"Без подтверждения: {sum(r['status'] != 'approved' for r in records)}")

    async def updated():
        await refresh_journal()
        await reload_rows()
        await refresh_options()

    async def open_row():
        if not table.selected:
            return
        row = table.selected[0]
        try:
            shift = await call(journal.get, row["id"])
            if shift["revision"] != row["revision"] or shift["organization_id"] != args[0]:
                await reload_rows()
                raise ValueError("Смена изменилась. Выберите строку заново.")
            await show_shift_waybill(journal, call, shift, edit_from_review, True, updated, report,
                                     return_label="К реестру")
        except Exception as exc:
            report(exc)

    async def edit_from_review(**kwargs):
        saved = await edit_shift(**kwargs)
        if saved:
            await reload_rows()
            await refresh_options()
        return saved

    async def edit_row():
        if table.selected:
            row = table.selected[0]
            try:
                await edit_from_review(shift_id=row["id"], expected_revision=row["revision"])
            except Exception as exc:
                report(exc)

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-6xl"):
        with ui.row().classes("rag-page-heading"):
            ui.label(f"Предварительный реестр · {args[1]} · {args[2]}").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        summary = ui.label("Загрузка смен…").props("role=status")
        columns = [dict(name=k, field=k, label=label, align="left") for k, label in (
            ("work_date", "Дата"), ("shift_number", "Смена"), ("status_label", "Статус"),
            ("waybill_number", "№ п/л"), ("equipment", "Техника по назначению"), ("employee_name", "Водитель / исполнитель"),
            ("hours", "Работа, ч"), ("tonnes", "Груз, т"), ("other_label", "Другие услуги"), ("organization", "Исполнитель"))]
        table = ListTable(columns=columns, rows=[], row_key="id", selection="single", pagination=15).classes("w-full").props(
            "flat bordered wrap-cells")
        table.on_filter_change(update_summary)
        _rental_labels(table)
        with table.selection_bar():
            ui.button("Изменить смену", icon="edit", on_click=edit_row).props("no-caps")
            ui.button("Открыть путевой лист", icon="description", on_click=open_row).props("flat no-caps")
        table.on_edit(edit_row)
    dialog.on("hide", dialog.delete)
    dialog.open()
    try:
        await reload_rows()
    except Exception as exc:
        dialog.close()
        report(exc)


def _rental_labels(table):
    table.add_slot("body-cell-employee_name", """
        <q-td :props="props">{{ props.value }}
          <div v-if="props.row.crew_rental" class="text-caption">Аренда с экипажем</div>
        </q-td>""")


def _table_rows(rows):
    return [dict(r, line_key=f'{r["shift_id"]}:{r.get("part", 0)}',
                 other_label="; ".join(f"{item['work']}: {round(item['hours'], 3):g} ч"
                                       for item in r.get("other_time", [])))
            for r in rows]


def _register_table(rows, columns, *, editable=False):
    rental = any(r.get("crew_rental") for r in rows)
    if rental:
        columns = [dict(c, label="Водитель / исполнитель") if c["name"] == "employee_name" else c for c in columns]
    if any(r.get("other_time") for r in rows):
        columns = [*columns, dict(name="other_label", field="other_label", label="Другие работы", align="left")]
    table = ListTable(columns=columns, rows=_table_rows(rows), row_key="line_key",
                      selection="single" if editable else None, pagination=15).classes("w-full").props("flat bordered wrap-cells")
    if rental:
        _rental_labels(table)
    return table


def _register_editor(store, call, args, document, report, refresh_options):
    rows = [dict(row) for row in document["rows"]]
    busy = False
    locked = document["delivery"] == "sent"

    async def history():
        try:
            events = await call(store.history, *args)
        except Exception as exc:
            report(exc)
            return

        def selection_changed():
            picked = history_table.selected
            sent = bool(picked and picked[0]["action"] == "sent")
            download_button.set_enabled(sent)
            download_button.set_text(f'Сданная версия {picked[0]["revision"]}' if sent else "Версия не сдана")

        async def download():
            if not history_table.selected or history_table.selected[0]["action"] != "sent":
                return
            revision = history_table.selected[0]["revision"]
            try:
                data = await call(store.delivered_xlsx, *args, revision)
                await _deliver(data, f"Сданный реестр {args[2]} {args[1]} v{revision}", False)
            except Exception as exc:
                report(exc)

        with ui.dialog() as log, ui.card().classes("w-full max-w-4xl"):
            with ui.row().classes("rag-page-heading"):
                ui.label("История сдачи").classes("rag-page-title")
                with ui.row().classes("rag-page-actions"):
                    ui.button("Закрыть", on_click=log.close).props("flat no-caps")
            fields = (("revision", "Версия"), ("when", "Дата и время"), ("actor_name", "Сотрудник"),
                      ("state", "Действие"), ("reason", "Причина исправления"))
            columns = [dict(name=k, field=k, label=label, align="left") for k, label in fields]
            items = [dict(r, when=datetime.fromisoformat(r["created_at"]).astimezone().strftime("%Y-%m-%d %H:%M"),
                          state="Сдан" if r["action"] == "sent" else "Открыт на исправление")
                     for r in events]
            history_table = ListTable(columns=columns, rows=items, row_key="revision", selection="single", pagination=15,
                                      on_select=selection_changed).classes("w-full").props("flat wrap-cells")
            with history_table.selection_bar():
                download_button = ui.button("Скачать версию", icon="download", on_click=download).props("no-caps")
        log.on("hide", log.delete)
        log.open()

    async def confirm(action):
        nonlocal busy
        if busy:
            return
        if not document["revision"] or rows != document["rows"]:
            report(ValueError("Сначала сохраните реестр и проверьте его состав."))
            return
        title, warning = {
            "sent": ("Подтвердить сдачу", "Реестр передан заказчику. Его смены и путевые листы будут заблокированы."),
            "correction": ("Открыть на исправление", "Связанные смены и путевые будут разблокированы. Потребуется повторная сдача."),
            "reconcile": ("Сверить со сменами", "Изменённые строки будут заменены данными смен, включая ручные правки. "
                          "Строки без подтверждения будут исключены, новые подтверждённые смены добавлены."),
        }[action]
        with ui.dialog() as prompt, ui.card().classes("w-full max-w-md"):
            ui.label(title).classes("text-lg font-semibold")
            ui.label(f'{args[2]} · {args[1]} · строк: {len(rows)}')
            ui.label(warning)
            reason = ui.textarea("Причина исправления").classes("w-full").props("maxlength=1000")
            reason.set_visibility(action == "correction")
            agree = ui.checkbox("Подтверждаю снятие блокировки")
            agree.set_visibility(action == "correction")
            with ui.row():
                ui.button("Отмена", on_click=prompt.close).props("flat")
                proceed = ui.button(title, on_click=lambda: prompt.submit(True)).props("no-caps")
                if action == "correction":
                    proceed.bind_enabled_from(agree, "value")
        busy = True
        try:
            if not await prompt:
                return
            if action == "reconcile":
                updated = await call(store.reconcile, *args, document["revision"])
            else:
                updated = await call(store.change_delivery, *args, document["revision"], action, reason.value or "")
            dialog.close()
            await refresh_options()
            _register_editor(store, call, args, updated, report, refresh_options)
        except Exception as exc:
            report(exc)
        finally:
            busy = False
            prompt.delete()

    def edit_row():
        if not table.selected or busy or locked:
            return
        pick = table.selected[0]
        selected = next(r for r in rows if r["shift_id"] == pick["shift_id"] and r.get("part") == pick.get("part"))

        def apply_changes():
            for key, field in inputs.items():
                previous = selected.get(key)
                if field.value != ("" if previous is None else str(previous)):
                    selected[key] = field.value
            table.update_rows(_table_rows(rows))
            editor.close()

        with ui.dialog() as editor, ui.card().classes("w-full max-w-lg"):
            ui.label("Строка реестра").classes("text-lg font-semibold")
            inputs = {}
            with ui.element("div").classes("grid grid-cols-1 sm:grid-cols-2 gap-2 w-full overflow-auto").style("max-height: 56vh"):
                for key, label in REGISTER_FIELDS.items():
                    if selected.get("tonnes") is not None:
                        if key in {"hours", "duty_hours", "rate_with_vat", "duty_rate_with_vat", "trips"}:
                            continue
                    elif key in {"tonnes", "tonne_rate"}:
                        continue
                    value = selected.get(key)
                    if selected.get("part") and key in {"hours", "workplace", "work_date", "shift_number", "waybill_number"}:
                        ui.label(f"{label}: {value}").classes("break-words")
                        continue
                    if key == "employee_name" and selected.get("crew_rental"):
                        ui.label(f"Исполнитель по аренде: {value}").classes("break-words")
                        continue
                    field = ui.input(label, value="" if value is None else str(value)).classes("w-full")
                    if key == "work_date":
                        field.props("type=date")
                    if key in {"hours", "duty_hours", "fuel_used", "fuel_filled", "rate_with_vat", "duty_rate_with_vat",
                               "tonnes", "tonne_rate"}:
                        field.props("inputmode=decimal")
                    if key in {"shift_number", "trips"}:
                        field.props("inputmode=numeric")
                    inputs[key] = field
            for item in selected.get("other_time", []):
                price = item["rate_with_vat"]
                tariff = f"{price:g} ₽/ч" if price is not None else "Нет тарифа"
                ui.label(f"{item['work']}: {item['hours']:g} ч · {tariff}")
            with ui.row():
                ui.button("Применить", on_click=apply_changes)
                ui.button("Отмена", on_click=editor.close).props("flat")
        editor.open()

    async def act(output=None):
        nonlocal document, busy
        if busy:
            return
        busy = True
        try:
            if not document["revision"] or rows != document["rows"]:
                document = await call(store.save, *args, document["revision"], rows)
            if output == "refresh":
                document = await call(store.refresh, *args, document["revision"])
            if rows != document["rows"]:
                rows[:] = [dict(r) for r in document["rows"]]
                table.update_rows(_table_rows(rows))
            if output in {"excel", "print"}:
                workbook = await call(store.xlsx, *args, revision=document["revision"])
                await _deliver(workbook, f"Реестр путевых листов — {args[2]} — {args[1]}", output == "print")
            else:
                ui.notify("Список смен обновлён" if output == "refresh" else "Реестр сохранён", type="positive")
        except Exception as exc:
            report(exc)
        finally:
            busy = False

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-6xl"):
        with ui.row().classes("rag-page-heading"):
            ui.label(f"Реестр путевых листов · {document['month']}").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                comment_button(store.journal, call, report, args[0], "register", args[1:],
                               f"Реестр · {document['month']} · {document['partner']}")
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        ui.label(f"{document['organization']} · {document['partner']}")
        with ui.row().classes("rag-page-tools"):
            ui.badge(DELIVERY_LABELS[document["delivery"]],
                     color={"draft":"grey-7", "sent":"positive", "correction":"negative"}[document["delivery"]])
            if locked:
                ui.button("Открыть на исправление", icon="lock_open", on_click=lambda: confirm("correction")).props("outline no-caps")
            else:
                ui.button("Отметить сдачу", icon="lock", on_click=lambda: confirm("sent")).props("outline no-caps")
                ui.button("Сверить со сменами", icon="sync", on_click=lambda: confirm("reconcile")).props("flat no-caps")
            if document["delivery"] != "draft":
                ui.button("История сдачи", icon="history", on_click=history).props("flat no-caps")
        fields = ["work_date", "waybill_number", "equipment", "registration_number", "employee_name"]
        if any(r.get("tonnes") is None for r in rows):
            fields += ["hours", "duty_hours"]
        if any(r.get("tonnes") for r in rows):
            fields += ["tonnes", "tonne_rate"]
        columns = [dict(name=k, field=k, label=REGISTER_FIELDS[k], align="left") for k in fields]
        table = _register_table(rows, columns, editable=not locked)
        if not locked:
            with table.selection_bar():
                ui.button("Изменить строку", icon="edit", on_click=edit_row).props("no-caps")
            table.on_edit(edit_row)
        with ui.row().classes("rag-page-tools"):
            if not locked:
                ui.button("Сохранить реестр", icon="save", on_click=lambda: act())
                ui.button("Добавить подтверждённые смены", icon="playlist_add", on_click=lambda: act("refresh")).props("flat")
            ui.button("Скачать Excel", icon="download", on_click=lambda: act("excel")).props("flat")
            ui.button("Версия для печати", icon="print", on_click=lambda: act("print")).props("flat")
    dialog.open()
