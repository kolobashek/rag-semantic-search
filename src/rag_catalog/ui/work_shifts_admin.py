"""Dispatcher directories and immutable waybill history in the existing UI shell."""

import re
from datetime import date
from pathlib import Path

from nicegui import run, ui

from rag_catalog.core.shift_operations import CATEGORIES, LICENCES, MARKS, UTM_LIMITS, VEHICLE_CATEGORIES
from rag_catalog.core.shift_payroll import PAY_DAYS, MonthlyPayroll, suggested_day
from rag_catalog.core.work_shifts import REFERENCE_LABELS, STATUS_LABELS, WorkShiftJournal

from .driver_groups import manage_driver_groups, position_directory
from .list_table import ListTable
from .shift_comments import comment_button, show_comments
from .state import _get_auth_db

FIELD_LABELS = dict(employee="Логин", employee_name="Фактически отработал", work_date="Дата", shift_number="Смена",
                    assigned_employee="Назначенный сотрудник", assigned_employee_name="Отражён для заказчика",
                    assigned_equipment="Техника для заказчика", exit_only="Выход без учёта часов", registration_number="Фактический госномер",
                    assigned_registration_number="Госномер для заказчика", time_from="Начало", time_to="Окончание",
                    work_lines="Выполненные работы", repair_minutes="Ремонт, мин", time_lines="Виды времени",
                    organization="Организация", equipment="Техника", workplace="Объект", partner="Контрагент",
                    waybill_number="Путевой лист", comment="Комментарий", work_minutes="Работа, мин",
                    break_minutes="Перерывы, мин", status="Статус", deleted="Удалена")


def _event_author(event):
    login = event["actor"]
    name = event["actor_name"]
    return f"{name} ({login})" if name != login else login


def event_signature(event):
    return f"{_event_author(event)} · {event['created_at'][:19].replace('T', ' ')} UTC"


def shift_signatures(events):
    lines = []
    for event in events:
        if event["action"] == "create":
            lines.append("Автор смены — " + event_signature(event))
            break
    for event in reversed(events):
        if event["action"] == "edit" and not event["waybill_template"]:
            lines.append("Последняя правка смены — " + event_signature(event))
            break
    return "\n".join(lines)


def show_shift_history(event):
    for key, (before, after) in event["changes"].items():
        if key == "status":
            before, after = STATUS_LABELS.get(before, before), STATUS_LABELS.get(after, after)
        ui.label(f"{FIELD_LABELS.get(key, key)}: {before if before is not None else '—'} → {after}").classes("break-words w-full")


def licence_fields():
    fields = {}
    for kind, label in LICENCES.items():
        doc = fields[kind] = {}
        with ui.expansion(label, icon="badge").classes("w-full"):
            if kind == "tractor":
                with ui.element("div").classes("grid grid-cols-2 gap-3 w-full"):
                    for key, title in (("series", "Серия УТМ"), ("number", "Номер УТМ")):
                        doc[key] = ui.input(title).props(
                            f"maxlength={UTM_LIMITS[key]} autocomplete=off clearable"
                        ).classes("min-w-0 w-full")
            doc["marks"] = ui.select(MARKS[kind], multiple=True, value=[], label=f"Открытые категории: {label}").props(
                "use-chips").classes("w-full")
            with ui.element("div").classes("grid grid-cols-1 sm:grid-cols-2 gap-3 w-full"):
                doc["since"] = ui.input("Дата выдачи").props("type=date stack-label").classes("min-w-0 w-full")
                doc["until"] = ui.input("Действительно до").props("type=date stack-label").classes("min-w-0 w-full")

    def read():
        docs = {}
        for kind, doc in fields.items():
            values = {key: field.value or ([] if key == "marks" else "") for key, field in doc.items()}
            if values["marks"] or values.get("series") or values.get("number"):
                docs[kind] = values
        return docs

    def load(docs):
        for kind, doc in fields.items():
            for key, field in doc.items():
                field.value = docs.get(kind, {}).get(key, [] if key == "marks" else "")

    return read, load


async def load_shift_journal(state):
    root = Path(__file__).resolve().parents[3]
    path = root / (state.cfg.get("work_shifts_db_path") or "data/work_shifts.db")
    auth = await run.io_bound(_get_auth_db, state)
    return await run.io_bound(WorkShiftJournal, path, auth)


def _employer_options(references, scope):
    return {r["id"]: r["name"] for r in references
            if r["kind"] == "organization" and r["organization_id"] == scope and not r.get("archived")}


def _add_employer_button(journal, call, report, scope, field, on_added):
    async def add():
        target = scope()
        if not target:
            return

        async def saved(org, name):
            references = await call(journal.references)
            if field.is_deleted or scope() != org:
                return
            options = _employer_options(references, org)
            chosen = next((key for key, label in options.items() if label == name), None)
            if chosen is None:
                raise ValueError("Организация недоступна. Обновите справочник.")
            on_added(references, chosen)

        await open_directory_editor(journal, call, {target: target}, "organization", saved, report)

    return ui.button(icon="add", on_click=add).props('flat round dense aria-label="Добавить организацию"').tooltip(
        "Добавить организацию")


def employer_picker(org, references, initial=None, *, journal=None, call=None, report=None):
    employer = ui.select({}, label="Работодатель", clearable=True).classes("w-full")

    def added(updated, selected):
        nonlocal references
        references = updated
        update(selected)

    if journal is not None:
        button = _add_employer_button(journal, call, report, lambda: org.value, employer, added)
        button.bind_visibility_from(employer, "visible")
        button.bind_enabled_from(org, "value", backward=bool)

    def update(selected=None):
        options = _employer_options(references, org.value)
        employer.set_options(options, value=selected if selected in options else None)
        employer.set_enabled(bool(options))

    update(initial)
    org.on_value_change(lambda: update())
    return employer


def _period_dates(period):
    start = date.fromisoformat(period["hired_on"]).strftime("%d.%m.%Y")
    if not period["dismissed_on"]:
        return "с " + start
    return start + " – " + date.fromisoformat(period["dismissed_on"]).strftime("%d.%m.%Y")


def _staff_rows(people, organizations, show_archive):
    """Keep distinct group assignments separately filterable across journals."""
    for person in people:
        if not show_archive and person.get("offline") and person["status"] == "blocked":
            continue
        memberships = person.get("driver_groups", {})
        groups = {}
        for org in person["organization_ids"]:
            if org not in organizations:
                continue
            group = memberships.get(org, {}).get("name") or "Без должности"
            groups.setdefault(group, []).append(org)
        for group, scopes in groups.items():
            dates = []
            for key in scopes:
                if value := person["hire_dates"].get(key):
                    day = date.fromisoformat(value).strftime("%d.%m.%Y")
                    dates.append(f"{organizations[key]}: {day}" if len(scopes) > 1 else day)
            periods = [p for p in person["employment_periods"] if p["organization_id"] in scopes]
            yield dict(person, staff_key=repr((person["username"], *scopes)), group_scopes=scopes, driver_group_name=group,
                       org_name=", ".join(organizations[k] for k in scopes),
                       login="" if person.get("offline") else person["username"],
                       hire_date_label="; ".join(dates) or "—",
                       employment_label="; ".join(f'{p["employer"]}: {_period_dates(p)}' for p in periods) or "—",
                       state=("Без входа" if person["status"] == "active" else "Архив") if person.get("offline")
                       else ("Активен" if person["status"] == "active" else "Отключён"))


async def _driver_group_fields(journal, call, org, row, report):
    previous = row.get("driver_groups", {}).get(org.value, {})
    old_id = previous.get("id", "")
    with ui.row().classes("w-full items-start gap-3"):
        group = ui.select({}, label="Должность", with_input=True).classes("flex-1 min-w-48")
        since = ui.input("Действует с", value=date.today().isoformat()).props("type=date stack-label").classes("w-40")
    hint = ui.label().classes("rag-meta")

    def update():
        changed = (group.value or "") != old_id
        since.set_visibility(changed)
        if changed:
            hint.set_text("С этой даты действуют условия оплаты выбранной должности.")
        elif old_id and previous.get("since"):
            hint.set_text("В должности с " + date.fromisoformat(previous["since"]).strftime("%d.%m.%Y"))
        else:
            hint.set_text("Должность определяет условия оплаты и тариф ремонта. Допуски задаются отдельно.")

    async def load():
        nonlocal previous, old_id
        scope = org.value
        previous = row.get("driver_groups", {}).get(scope, {})
        old_id = previous.get("id", "")
        group.disable()
        group.set_options({}, value=None)
        since.set_value(date.today().isoformat())
        if not scope:
            return
        try:
            choices = await call(journal.driver_groups, scope)
            if org.value != scope or group.is_deleted:
                return
            options = {"": "Без должности", **{r["id"]: r["name"] for r in choices if not r["archived"]}}
            if old_id and old_id not in options:
                options[old_id] = previous["name"] + " (архив)"
            group.set_options(options, value=old_id)
            group.enable()
            update()
        except Exception as exc:
            report(exc)

    def read():
        selected = group.value or ""
        if not group.enabled or selected == old_id:
            return {}
        if not since.value:
            raise ValueError("Укажите дату изменения должности")
        return dict(driver_group=selected, driver_group_since=since.value, driver_group_previous=old_id)

    group.on_value_change(update)
    org.on_value_change(load)
    update()
    await load()
    return read, group, since


def _possible_namesake(first, second):
    """Compare full names and initials without conflating different full names."""
    def parts(value):
        words = re.findall(r"[^\W\d_]+(?:-[^\W\d_]+)*", value.replace("Ё", "Е").replace("ё", "е"))
        if len(words) == 2 and len(words[1]) == 2 and words[1].isupper():
            words = [words[0], *words[1]]
        return [word.casefold() for word in words]

    left, right = parts(first), parts(second)
    if not left or not right or left[0] != right[0]:
        return False
    return all(a == b or (min(len(a), len(b)) == 1 and a[0] == b[0])
               for a, b in zip(left[1:], right[1:]))


async def _confirm_new_employee(journal, call, scope, name):
    matches = [r for r in await call(journal.employees) if scope in r["organization_ids"]
               and _possible_namesake(name, r["display_name"])]
    if not matches:
        return True
    with ui.dialog() as confirm, ui.card().classes("w-full max-w-md"):
        ui.label("Похожий сотрудник уже есть").classes("text-lg font-semibold")
        for person in matches:
            ui.label(person["display_name"] + (" (в архиве)" if person["status"] == "blocked" else ""))
        with ui.row():
            ui.button("Вернуться", on_click=confirm.close).props("flat no-caps")
            ui.button("Это другой сотрудник", on_click=lambda: confirm.submit(True)).props("no-caps")
    proceed = await confirm
    confirm.delete()
    return proceed


async def edit_employment(journal, call, org, report, *, employee=None, employer_id=None):
    """Edit a dated roster without changing account roles or existing waybills."""
    try:
        employers = _employer_options(await call(journal.references), org)
        people = {r["username"]: r for r in await call(journal.employees) if org in r["organization_ids"]}
    except Exception as exc:
        report(exc)
        return
    names = {k: r["display_name"] + (" (без входа)" if r.get("offline") else f" ({k})")
             for k, r in people.items() if r["status"] == "active" or k == employee}
    if not names:
        ui.notify("Сначала добавьте сотрудника в справочник.", type="warning")
        return
    editing = {}
    periods = []
    with ui.dialog() as dialog, ui.card().classes("w-full max-w-3xl"):
        with ui.row().classes("rag-page-heading"):
            ui.label("Периоды работы").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        person = ui.select(names, label="Сотрудник", with_input=True,
                           value=employee if employee in names else None).classes("w-full")
        person.set_enabled(employee is None)
        columns = [dict(name=k, field=k, label=label, align="left") for k, label in (
            ("employer", "Работодатель"), ("hired_on", "Принят"), ("dismissed_on", "Уволен"))]
        history = ListTable(columns=columns, rows=[], row_key="id", selection="single", pagination=15).classes("w-full").props(
            'flat wrap-cells no-data-label="Нет периодов работы"')
        empty = ui.label("В справочнике нет действующих организаций для путевых листов.")
        empty.set_visibility(not employers)
        ui.separator()
        title = ui.label("Новый период").classes("font-semibold")

        def added(references, selected):
            nonlocal employers
            employers = _employer_options(references, org)
            employer.set_options(employers, value=selected)
            empty.set_visibility(False)
            save_button.set_enabled(bool(person.value))

        with ui.row().classes("w-full items-center gap-2 flex-nowrap"):
            employer = ui.select(employers, label="Работодатель").classes("flex-1 min-w-0")
            _add_employer_button(journal, call, report, lambda: org, employer, added)
        with ui.row().classes("w-full gap-3"):
            start = ui.input("Дата приёма").props("type=date stack-label").classes("grow")
            end = ui.input("Дата увольнения").props("type=date stack-label clearable").classes("grow")

        def form(period=None):
            nonlocal editing
            editing = period or {}
            options = dict(employers)
            if period:
                options.setdefault(period["employer_id"], period["employer"] + " (архив)")
            initial = employer_id if employer_id in options else next(iter(options)) if len(options) == 1 else None
            employer.set_options(options, value=editing.get("employer_id", initial))
            first = people.get(person.value, {}).get("hire_dates", {}).get(org, "") if not periods else ""
            start.value = editing.get("hired_on", first)
            end.value = editing.get("dismissed_on", "")
            title.set_text("Изменить период" if period else "Новый период")
            cancel_edit.set_visibility(bool(period))
            save_button.set_enabled(bool(person.value and options))

        def edit_selected():
            if history.selected:
                form(history.selected[0])
                history.selected = []

        with history.selection_bar():
            ui.button("Изменить период", icon="edit", on_click=edit_selected).props("no-caps")
        history.on_edit(edit_selected)

        async def load():
            nonlocal periods
            key = person.value
            history.update_rows([])
            save_button.disable()
            try:
                rows = await call(journal.employment_periods, org, key) if key else []
            except Exception as exc:
                report(exc)
                return
            if key != person.value:
                return
            periods = rows
            history.update_rows(rows)
            form()

        async def save():
            if not person.value or not employer.value:
                ui.notify("Выберите сотрудника и работодателя", type="warning")
                return
            save_button.disable()
            key = person.value
            try:
                await call(journal.save_employment, organization_id=org, employee=key, employer_id=employer.value,
                           hired_on=start.value, dismissed_on=end.value, period_id=editing.get("id"),
                           revision=editing.get("revision"))
                dialog.submit(key)
            except Exception as exc:
                report(exc)
                save_button.enable()

        with ui.row().classes("w-full justify-end"):
            cancel_edit = ui.button("Новый период", on_click=lambda: form()).props("flat")
            save_button = ui.button("Сохранить период", icon="save", on_click=save)
        person.on_value_change(load)
        await load()
    result = await dialog
    dialog.delete()
    return result


async def _employee_card(journal, call, scope, row):
    categories = row["categories"]
    if len(row["organization_ids"]) > 1:
        categories = (await call(journal.qualifications, scope)).get(row["username"], [])
    return dict(row, organization_ids=[scope], hire_date=row["hire_dates"].get(scope, ""),
                categories=categories, licences=await call(journal.staff_licences, scope, row["username"]),
                employment_periods=await call(journal.employment_periods, scope, row["username"]))


async def directory_card(journal, call, scope, kind, value, refs):
    if kind == "employee":
        person = next((p for p in await call(journal.employees)
                       if p["username"] == value and scope in p["organization_ids"]), None)
        if person:
            return await _employee_card(journal, call, scope, person) if person["editable"] else person
    else:
        record = next((r for r in refs if r["kind"] == kind and r["organization_id"] == scope
                       and r["name"] == value), None)
        if record:
            return record
    raise ValueError("Карточка недоступна. Обновите справочник.")


async def show_assignment_review(journal, call, scope, org_name, report, on_saved, *, company, day,
                                 equipment, category, query):
    """Keep the editor underneath open; the review never assigns a person."""
    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg"):
        with ui.row().classes("w-full items-center justify-between"):
            ui.label("Проверка допуска").classes("text-lg font-semibold")
            ui.button(icon="close", on_click=dialog.close).props("flat round dense").tooltip("Закрыть")
        ui.label(f"{company} · {day}").classes("text-sm")
        with ui.row().classes("w-full items-center flex-nowrap"):
            name = ui.input("Фамилия сотрудника", value=query).classes("grow min-w-0")
            search = ui.button(icon="search").props('flat round aria-label="Проверить фамилию"').tooltip("Проверить")
        results = ui.column().classes("w-full gap-2")

        async def edit(kind, key):
            try:
                refs = await call(journal.references)
                row = await directory_card(journal, call, scope, kind, key if kind == "employee" else equipment, refs)

                async def saved(org, value):
                    nonlocal equipment
                    if kind == "equipment":
                        equipment = value
                    await on_saved(kind, value)
                    if dialog.value:
                        await review()

                with dialog:
                    await open_directory_editor(journal, call, {scope: org_name}, kind, saved, report,
                                          references=refs, row=row)
            except Exception as exc:
                report(exc)

        async def review():
            search.disable()
            try:
                text = name.value.strip()
                data = await call(journal.assignment_review, organization_id=scope, organization=company,
                                  work_date=day, equipment=equipment, category=category, query=text)
                if not dialog.value:
                    return
                results.clear()
                with results:
                    if equipment:
                        ui.label(equipment).classes("font-medium break-words")
                        if data["machine_issue"]:
                            ui.label(data["machine_issue"]).classes("text-negative")
                        ui.button("Карточка техники", icon="edit", on_click=lambda: edit("equipment", None)).props("flat no-caps")
                    if len(text) < 2:
                        ui.label("Введите не менее двух букв фамилии.").classes("text-sm")
                    elif not data["people"]:
                        ui.label("Совпадений в этом журнале нет.")
                    for person in data["people"]:
                        ui.separator()
                        ui.label(person["name"]).classes("font-semibold break-words")
                        for reason in person["reasons"]:
                            ui.label(reason).classes("text-negative")
                        for note in person["notes"]:
                            ui.label(note).classes("text-sm")
                        if not person["reasons"] and not data["machine_issue"]:
                            ui.label("По выбранным условиям ограничений нет.").classes("text-positive")
                        if person["editable"]:
                            ui.button("Карточка сотрудника", icon="edit",
                                      on_click=lambda key=person["employee"]: edit("employee", key)).props("flat no-caps")
                        else:
                            ui.label("Карточку с дополнительными ролями изменяет администратор.").classes("text-sm")
                    if data["more"]:
                        ui.label("Показаны первые пять совпадений. Уточните фамилию.").classes("text-sm")
            except Exception as exc:
                report(exc)
            finally:
                if not search.is_deleted:
                    search.enable()

        search.on_click(review)
        name.on("keydown.enter", review)
        dialog.open()
        await review()


def _crew_fields(journal, call, scope, row, report):
    existing = row.get("crew_rentals", [])
    entries = []
    loaded = False

    async def open_fields():
        nonlocal loaded
        trigger.disable()
        try:
            companies = _employer_options(await call(journal.references), scope)
            people = await call(journal.users, organization_id=scope)
        except Exception as exc:
            trigger.enable()
            report(exc)
            return

        def add(company=None, employee=None, provider=None):
            with panel, ui.row().classes("w-full items-center gap-2 flex-nowrap") as line:
                with ui.column().classes("grow min-w-0 gap-1"):
                    if provider:
                        ui.label(f"Арендодатель: {provider}").classes("text-sm")
                    issuer = ui.select(companies, label="Организация в путевом листе",
                                       value=company).classes("w-full")
                    person = ui.select(people, label="Исполнитель по аренде", value=employee,
                                       with_input=True).classes("w-full")
                pair = (issuer, person)
                entries.append(pair)

                def remove():
                    entries.remove(pair)
                    line.delete()

                ui.button(icon="remove_circle_outline", on_click=remove).props("flat round").tooltip("Убрать привязку")

        trigger.set_visibility(False)
        for item in existing:
            companies.setdefault(item["company_id"], item["company"] + " (архив)")
            people.setdefault(item["employee"], "Сотрудник недоступен")
        for item in existing:
            add(item["company_id"], item["employee"], item.get("provider"))
        if not existing:
            add()
        loaded = True
        more.set_visibility(True)

        def another():
            add()
        more.on_click(another)

    trigger = ui.button(f"Аренда с экипажем · {len(existing)}", icon="handshake",
                        on_click=open_fields).props("flat no-caps")
    panel = ui.column().classes("w-full gap-2")
    more = ui.button("Добавить привязку", icon="add").props("flat no-caps")
    more.set_visibility(False)

    def read():
        if not loaded:
            return None
        return [(company.value, person.value) for company, person in entries if company.value or person.value]
    return read


def equipment_fields(row, kind_field=None):
    with ui.column().classes("w-full gap-3") as fields:
        with ui.row().classes("w-full gap-3"):
            registration = ui.input("Госномер", value=row.get("registration_number", "")).props("maxlength=32").classes("flex-1 min-w-0")
            fleet = ui.input("Бортовой номер", value=row.get("fleet_number", "")).props("maxlength=32").classes("flex-1 min-w-0")
        working = ui.input("Рабочее название", value=row.get("working_name", "")).props("maxlength=80 clearable").classes("w-full")
        category = ui.select(VEHICLE_CATEGORIES, label="Категория техники",
                             value=row.get("equipment_category") or None).classes("w-full")
        doc_kind = ui.select(LICENCES, label="Требуемое удостоверение", value=row.get("licence_kind") or None).classes("w-full")
        doc_mark = ui.select(MARKS.get(doc_kind.value, []), label="Требуемая категория прав",
                             value=row.get("licence_mark") or None).classes("w-full")
        doc_kind.on_value_change(lambda: doc_mark.set_options(MARKS.get(doc_kind.value, []), value=None))
    if kind_field is not None:
        fields.bind_visibility_from(kind_field, "value", value="equipment")

    def read():
        return dict(registration_number=registration.value or "", fleet_number=fleet.value or "",
                    working_name=working.value or "", equipment_category=category.value or "",
                    licence_kind=doc_kind.value or "", licence_mark=doc_mark.value or "")
    return read


async def open_directory_editor(journal, call, organizations, kind, on_saved, report, *, row=None, choose_kind=False,
                          references=(), employer_id=None):
    row = row or {}
    employee = kind == "employee"
    if employee and row and not row["editable"]:
        ui.notify("Дополнительные роли меняет администратор в настройках", type="warning")
        return
    default_org = next(iter(organizations)) if len(organizations) == 1 else None
    existing_org = row["organization_ids"][0] if employee and row else row.get("organization_id")
    card_days = await call(MonthlyPayroll(journal).card_days, row.get("username", "")) if employee else {}
    with ui.dialog() as editor, ui.card().classes("w-full max-w-lg").style("background: var(--rag-surface-strong)"):
        titles = {"employee": "Сотрудник", "organization": "Организация в путевом листе", "equipment": "Техника",
                  "partner": "Контрагент", "workplace": "Объект"}
        with ui.row().classes("w-full items-center justify-between"):
            ui.label("Запись справочника" if choose_kind else titles[kind]).classes("text-lg")
            if row:
                comment_button(journal, call, report, existing_org, kind,
                               row["username"] if employee else row["id"],
                               row["display_name"] if employee else row["name"])
        org = ui.select(organizations, label="Организация журнала",
                        value=existing_org or default_org).classes("w-full")
        org.set_enabled(not row)
        org.set_visibility(len(organizations) > 1)
        if employee:
            with_login = ui.checkbox("Создать учётную запись для входа", value=bool(row and not row.get("offline")))
            with_login.set_visibility(not row)
            username = ui.input("Логин", value=row.get("username", "")).classes("w-full")
            username.set_enabled(not row)
            name = ui.input("ФИО", value=row.get("display_name", "")).classes("w-full")
            with ui.row().classes("w-full gap-3 items-center"):
                with ui.row().classes("flex-1 min-w-48 items-center gap-2 flex-nowrap"):
                    # The directory may have stayed open while a previous employee added an employer.
                    employer = employer_picker(org, await call(journal.references), employer_id, journal=journal,
                                               call=call, report=report).classes("flex-1 min-w-0")
                hire_date = ui.input("Дата приёма", value=row.get("hire_date", "")).props("type=date stack-label clearable")
            if row:
                with ui.column().classes("w-full gap-1"):
                    async def change_periods():
                        periods_button.disable()
                        try:
                            saved = await edit_employment(journal, call, existing_org, report,
                                                          employee=row["username"], employer_id=employer.value)
                            if saved:
                                periods = await call(journal.employment_periods, existing_org, saved)
                                if not editor.is_deleted:
                                    show_periods(periods)
                                await on_saved(existing_org, saved)
                        except Exception as exc:
                            report(exc)
                        finally:
                            if not editor.is_deleted:
                                periods_button.enable()

                    employment = ui.column().classes("w-full gap-1")
                    periods_button = ui.button("Периоды работы", icon="date_range", on_click=change_periods).props(
                        "flat no-caps").classes("self-start")

                def show_periods(periods):
                    employer.set_visibility(not periods)
                    if periods:
                        employer.set_value(None)
                    employment.clear()
                    with employment:
                        if not periods:
                            ui.label("Работодатель не указан").classes("text-sm")
                        for period in periods:
                            label = period["employer"] + (" (архив)" if period["archived"] else "")
                            ui.label(f"{label} · {_period_dates(period)}").classes("w-full break-words text-sm")

                show_periods(row["employment_periods"])
            read_group, job, job_start = await _driver_group_fields(journal, call, org, row, report)
            categories = ui.select(CATEGORIES, value=row.get("categories", []), multiple=True,
                                   label="Категории сотрудника").props("use-chips").classes("w-full")
            if card_days:
                pay_day = ui.select({0: "По категории", **PAY_DAYS}, value=card_days.get(org.value, 0),
                                    label="День выплаты зарплаты").classes("w-full")

                async def update_schedule():
                    selection = org.value, job.value, job_start.value
                    day = suggested_day(categories.value or [])
                    hint = "По категории · " + PAY_DAYS[day] if day else "Не определён, выберите день"
                    if job.value and org.value in card_days and job_start.value:
                        try:
                            groups = await call(journal.driver_groups, org.value, terms_on=job_start.value)
                            if selection != (org.value, job.value, job_start.value) or pay_day.is_deleted:
                                return
                            group_day = next((g.get("terms", {}).get("pay_day") for g in groups if g["id"] == job.value), 0)
                            if group_day:
                                hint = "По должности · " + PAY_DAYS[group_day]
                        except Exception as exc:
                            report(exc)
                    pay_day.set_options({0: hint, **PAY_DAYS}, value=pay_day.value)
                    pay_day.set_visibility(org.value in card_days)

                async def switch_scope():
                    pay_day.set_value(card_days.get(org.value, 0))
                    await update_schedule()

                job.on_value_change(update_schedule)
                job_start.on_value_change(update_schedule)
                categories.on_value_change(update_schedule)
                org.on_value_change(switch_scope)
                await update_schedule()
            read_docs,load_docs = licence_fields()
            load_docs(row.get("licences",{}))
            password = ui.input("Временный пароль", password=True, password_toggle_button=True).props(
                'hint="Не менее 12 символов" autocomplete=new-password').classes("w-full")
            username.bind_visibility_from(with_login, "value")
            password.bind_visibility_from(with_login, "value")
        else:
            kind_field = ui.select(REFERENCE_LABELS, label="Справочник", value=kind).classes("w-full")
            kind_field.set_enabled(not row)
            kind_field.set_visibility(choose_kind)
            name = ui.input("Название", value=row.get("equipment_name") or row.get("name", "")).props("maxlength=200").classes("w-full")
            read_equipment = equipment_fields(row, kind_field)
            read_crew = _crew_fields(journal, call, existing_org, row, report) if row and kind == "equipment" else None
        archived = ui.checkbox("В архиве", value=row.get("status") == "blocked" if employee else bool(row.get("archived")))
        archived.set_visibility(bool(row))

        async def save():
            button.disable()
            try:
                if not org.value:
                    raise ValueError("Выберите организацию")
                if employee:
                    value = (username.value or "").strip().lower()
                    if not row and name.value and not await _confirm_new_employee(journal, call, org.value, name.value):
                        return
                    previous_day = card_days.get(org.value)
                    changed = previous_day is not None and pay_day.value != previous_day
                    value = await call(journal.save_employee, offline=not with_login.value, categories=categories.value,
                                       pay_day=pay_day.value if changed else None, previous_day=previous_day,
                                       licences=read_docs(), username=value, display_name=name.value or "",
                                       employer_id=employer.value, **read_group(),
                                       hire_date=hire_date.value or "", password=password.value or "", create=not row,
                                       archived=archived.value, organization_id=org.value)
                    password.set_value("")
                else:
                    equipment = read_equipment() if kind_field.value == "equipment" else {}
                    if equipment and not archived.value and not all(equipment[k] for k in ("equipment_category", "licence_kind", "licence_mark")):
                        raise ValueError("Выберите категорию техники, удостоверение и категорию прав")
                    value = await call(journal.save_reference, kind_field.value, name.value or "",
                                       record_id=row.get("id"), revision=row.get("revision"), archived=archived.value,
                                       organization_id=org.value,
                                       crew_rentals=read_crew() if read_crew and not archived.value else None,
                                       **equipment)
                editor.close()
                await on_saved(org.value, value)
            except Exception as exc:
                report(exc)
            finally:
                button.enable()

        with ui.row():
            ui.button("Отмена", on_click=editor.close).props("flat")
            button = ui.button("Сохранить", icon="save", on_click=save)
    editor.on("hide", editor.delete)
    editor.open()


def _edit_equipment_group(journal, call, rows, refresh, report):
    versions = [(r["id"], r["revision"]) for r in rows]
    fields = {}

    def changes():
        return {key: choice.value for key, (enabled, choice) in fields.items() if enabled.value}

    def update():
        patch = changes()
        submit.set_enabled(bool(patch) and all(patch.values()))

    def field(key, label, options):
        values = {r[key] for r in rows}
        value = next(iter(values)) if len(values) == 1 else None
        with ui.row().classes("items-center w-full flex-nowrap"):
            enabled = ui.checkbox().props(f'aria-label="Изменить: {label}"').tooltip("Изменить поле")
            choice = ui.select(options, value=value or None, label=label).props("stack-label").classes("grow min-w-0")
            choice.props["placeholder"] = "Разные значения" if len(values) > 1 else "Не заполнено"
            choice.bind_enabled_from(enabled, "value")
            enabled.on_value_change(update)
            choice.on_value_change(update)
            fields[key] = enabled, choice
        return choice

    async def save():
        submit.disable()
        try:
            count = await call(journal.batch_equipment, versions, changes())
            dialog.close()
            await refresh()
            ui.notify(f"Изменено карточек: {count} из {len(rows)}", type="positive")
        except Exception as exc:
            report(exc)
        finally:
            update()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg"):
        ui.label(f"Изменить технику · выбрано: {len(rows)}").classes("text-lg font-semibold")
        with ui.column().classes("w-full gap-1 overflow-y-auto max-h-32"):
            for record in rows:
                ui.label(record["name"]).classes("text-sm break-words")
        field("equipment_category", "Категория техники", VEHICLE_CATEGORIES)
        kind = field("licence_kind", "Вид удостоверения", LICENCES)
        all_marks = list(dict.fromkeys(mark for marks in MARKS.values() for mark in marks))
        mark = field("licence_mark", "Категория прав", MARKS.get(kind.value, all_marks))

        def filter_marks():
            options = MARKS.get(kind.value, all_marks) if fields["licence_kind"][0].value else all_marks
            mark.set_options(options, value=mark.value if mark.value in options else None)
            update()

        kind.on_value_change(filter_marks)
        fields["licence_kind"][0].on_value_change(filter_marks)
        with ui.row().classes("w-full justify-end"):
            ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
            submit = ui.button("Применить к выбранным", icon="save", on_click=save).props("no-caps")
            submit.disable()
    dialog.open()


async def show_shift_administration(state, journal):
    if journal is None:
        return
    loading_history = False

    async def call(method, *args, **kwargs):
        return await run.io_bound(method, state.auth_token, *args, **kwargs)

    organizations = await call(journal.organizations, manage=True)
    all_refs = []

    def report(exc):
        ui.notify(str(exc) if isinstance(exc, (ValueError, PermissionError)) else "Не удалось выполнить операцию",
                  type="negative", timeout=10000, close_button=True)

    async def reference_editor(row=None):
        await open_directory_editor(journal, call, organizations, (row or {}).get("kind", "organization"),
                              lambda org, value: refresh_references(), report, row=row, choose_kind=True)

    def selection_changed():
        count = len(refs.selected)
        comments.set_enabled(count == 1)
        edit_refs.set_enabled(count > 0)
        edit_refs.set_text(f"Изменить выбранные ({count})" if count > 1 else "Изменить")

    async def edit_selected():
        selected = {r["id"] for r in refs.selected}
        rows = [r for r in refs.rows if r["id"] in selected]
        if len(rows) == 1:
            await reference_editor(rows[0])
        elif not rows or len(rows) > 50 or any(r["kind"] != "equipment" or r["archived"] for r in rows):
            report(ValueError("Для группового изменения выберите до 50 действующих единиц техники"))
        elif len({r["organization_id"] for r in rows}) != 1:
            report(ValueError("Выберите технику одного журнала"))
        else:
            _edit_equipment_group(journal, call, rows, refresh_references, report)

    async def choose_scope(scopes, title):
        if len(scopes) == 1:
            return scopes[0]
        with ui.dialog() as choose, ui.card():
            ui.label(title)
            for key in scopes:
                ui.button(organizations[key], on_click=lambda key=key: choose.submit(key)).props("flat")
        scope = await choose
        choose.delete()
        return scope

    async def employee_scope(row):
        return await choose_scope(row["group_scopes"], row["display_name"])

    async def edit_assignments():
        scope = await choose_scope(list(organizations), "Назначения · Выберите журнал")
        if scope:
            try:
                await manage_driver_groups(journal, call, scope, assignments=True)
                await refresh_employees()
            except Exception as exc:
                report(exc)

    async def directory_comments(employee=False):
        table = staff if employee else refs
        if not table.selected:
            ui.notify("Выберите сотрудника" if employee else "Выберите запись", type="warning")
            return
        row = table.selected[0]
        if employee:
            scope = await employee_scope(row)
            if scope:
                await show_comments(journal, call, report, scope, "employee", row["username"],
                                    f'{row["display_name"]} · {organizations[scope]}')
        else:
            await show_comments(journal, call, report, row["organization_id"], row["kind"], row["id"], row["name"])

    async def periods_editor():
        if not staff.selected:
            ui.notify("Выберите сотрудника", type="warning")
            return
        row = staff.selected[0]
        scope = await employee_scope(row)
        if scope and await edit_employment(journal, call, scope, report, employee=row["username"]):
            await refresh_employees()

    async def employee_editor(row=None):
        if row and row["editable"]:
            scope = await employee_scope(row)
            if not scope:
                return
            row = await _employee_card(journal, call, scope, row)
        await open_directory_editor(journal, call, organizations, "employee", lambda org, value: refresh_employees(),
                              report, row=row, references=all_refs)

    async def edit_categories():
        if not staff.selected:
            return
        person = staff.selected[0]
        scopes = {k:organizations[k] for k in person["group_scopes"] if k in organizations}
        with ui.dialog() as child, ui.card().classes("w-full max-w-md"):
            ui.label("Допуски: " + person["display_name"]).classes("text-lg")
            org = ui.select(scopes,value=next(iter(scopes)),label="Организация журнала")
            org.set_visibility(len(scopes)>1)
            categories = ui.select(CATEGORIES,multiple=True,value=[],label="Категории сотрудника").props("use-chips").classes("w-full")
            read_docs,load_docs = licence_fields()
            async def load():
                scope = org.value
                submit.disable()
                load_docs({})
                try:
                    current = await call(journal.qualifications,scope)
                    docs = await call(journal.staff_licences,scope,person["username"])
                    if org.value==scope:
                        categories.value = current.get(person["username"],[])
                        load_docs(docs)
                        submit.enable()
                except Exception as exc:
                    report(exc)
            async def save():
                submit.disable()
                try:
                    await call(journal.set_categories,org.value,person["username"],categories.value,licences=read_docs())
                    child.close()
                    await refresh_employees()
                except Exception as exc:
                    report(exc)
                finally:
                    submit.enable()
            org.on_value_change(load)
            with ui.row():
                ui.button("Отмена",on_click=child.close).props("flat")
                submit=ui.button("Сохранить",icon="save",on_click=save)
        child.open()
        await load()

    def filter_references():
        text = (find_ref.value or "").strip().casefold().replace("ё", "е")
        refs.rows = [r for r in all_refs if (not ref_kind.value or ref_kind.value == r["kind"])
                     and text in r["display_name"].casefold().replace("ё", "е")]
        refs.selected = []
        selection_changed()
        refs.update()

    async def refresh_references():
        try:
            all_refs[:] = [dict(r, kind_label=REFERENCE_LABELS[r["kind"]], org_name=organizations.get(r["organization_id"], ""),
                               display_name=" · ".join(filter(None, (r["name"], r.get("working_name")))),
                               category_label=VEHICLE_CATEGORIES.get(r["equipment_category"], ""),
                               permit_label=" ".join(filter(None, ({"tractor": "УТМ", "road": "ВУ"}.get(r["licence_kind"]), r["licence_mark"]))),
                               state="Архив" if r["archived"] else "Активна")
                           for r in await call(journal.references, archived=True)]
            filter_references()
        except Exception as exc:
            report(exc)

    async def refresh_employees():
        try:
            staff.rows = list(_staff_rows(await call(journal.employees), organizations, show_archive.value))
        except Exception as exc:
            report(exc)

    actions = {**STATUS_LABELS, "create": "Создание", "edit": "Изменение",
               "delete": "Удаление", "restore": "Восстановление"}

    async def refresh_history():
        nonlocal loading_history
        if loading_history:
            return
        loading_history = True
        try:
            rows = await call(journal.audit_index)
            events.update_rows([dict(id=r["id"], shift_id=r["shift_id"], author=_event_author(r),
                                     action=actions.get(r["action"], r["action"]), created_at=r["created_at"][:19])
                                for r in rows])
        except Exception as exc:
            events.update_rows([])
            report(exc)
        finally:
            loading_history = False

    async def show_event():
        if not events.selected:
            return
        try:
            event = await call(journal.audit_event, events.selected[0]["id"])
        except Exception as exc:
            report(exc)
            return
        with ui.dialog() as details, ui.card().classes("w-full max-w-2xl"):
            with ui.row().classes("rag-page-heading"):
                action = actions.get(event["action"], event["action"])
                ui.label(f"Смена №{event['shift_id']} · {action}").classes("rag-page-title")
                with ui.row().classes("rag-page-actions"):
                    ui.button("Закрыть", on_click=details.close).props("flat no-caps")
            ui.label(event_signature(event)).classes("break-words")
            if event["reason"]:
                ui.label(event["reason"]).classes("break-words")
            show_shift_history(event)
        details.open()

    async def switch_tab(event):
        if event.value == history_tab.props["name"]:
            await refresh_history()
        elif event.value == positions_tab.props["name"]:
            await refresh_positions()

    def columns(fields):
        return [dict(name=key, field=key, label=label, align="left", sortable=True) for key, label in fields]

    async def edit_employee():
        if staff.selected:
            await employee_editor(staff.selected[0])

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-5xl").style("background: var(--rag-surface-strong)"):
        with ui.row().classes("rag-page-heading"):
            ui.label("Справочники смен").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        with ui.tabs().classes("w-full") as tabs:
            references_tab = ui.tab("Техника и организации")
            employees_tab = ui.tab("Сотрудники")
            positions_tab = ui.tab("Должности")
            history_tab = ui.tab("История всех путевых")
        with ui.tab_panels(tabs, value=references_tab).classes("w-full").style("max-height: 65vh; overflow-y: auto"):
            with ui.tab_panel(references_tab):
                with ui.row().classes("rag-page-tools"):
                    ref_kind = ui.select({"": "Все справочники", **REFERENCE_LABELS}, value="",
                                         label="Тип записи", on_change=filter_references).classes("w-48")
                    find_ref = ui.input("Название или номер", on_change=filter_references).props("clearable debounce=150").classes("grow min-w-44")
                    ui.button("Добавить запись", icon="add", on_click=lambda: reference_editor()).props("no-caps")
                    ui.button(icon="refresh", on_click=refresh_references).props("flat").tooltip("Обновить справочники")
                scope_fields = (("org_name", "Журнал"),) if len(organizations)>1 else ()
                refs = ListTable(columns=columns((*scope_fields, ("kind_label", "Справочник"), ("display_name", "Название"),
                                               ("category_label", "Категория техники"), ("permit_label", "Права"), ("state", "Статус"))),
                                rows=[], row_key="id", selection="multiple", on_select=selection_changed,
                                pagination=15).classes("w-full").props("flat wrap-cells")
                with refs.selection_bar():
                    edit_refs = ui.button("Изменить", icon="edit", on_click=edit_selected).props("outline no-caps")
                    comments = ui.button(icon="forum", on_click=lambda: directory_comments()).props(
                        'flat aria-label="Комментарии к записи"').tooltip("Комментарии к записи")
                refs.on_edit(edit_selected)
                selection_changed()
            with ui.tab_panel(employees_tab):
                with ui.row().classes("rag-page-tools"):
                    ui.input("Поиск по ФИО", on_change=lambda e: staff.set_filter(e.value or "")).props(
                        "clearable debounce=150").classes("grow min-w-44")
                    ui.button("Добавить сотрудника", icon="person_add", on_click=lambda: employee_editor())
                    ui.button("Назначения", icon="work_outline", on_click=edit_assignments).props("outline no-caps")
                    ui.button(icon="refresh", on_click=refresh_employees).props("flat").tooltip("Обновить сотрудников")
                    show_archive = ui.checkbox("Показать архив", on_change=refresh_employees)
                staff = ListTable(columns=columns((("display_name", "ФИО"), ("driver_group_name", "Должность"),
                                                   *scope_fields, ("login", "Логин"),
                                                   ("hire_date_label", "Дата приёма"), ("employment_label", "Периоды работы"),
                                                   ("state", "Статус"))),
                                 rows=[], row_key="staff_key", group_by="driver_group_name",
                                 selection="single", pagination=15).classes("w-full").props("flat wrap-cells")
                with staff.selection_bar():
                    ui.button(icon="forum", on_click=lambda: directory_comments(True)).props(
                        'flat aria-label="Комментарии к сотруднику"').tooltip("Комментарии к сотруднику")
                    ui.button("Периоды работы", icon="date_range", on_click=periods_editor).props("flat")
                    ui.button("Допуски",icon="badge",on_click=edit_categories).props("flat")
                    ui.button(icon="edit", on_click=edit_employee).props(
                        "flat aria-label='Изменить сотрудника'").tooltip("Изменить или архивировать сотрудника")
                staff.on_edit(edit_employee)
            with ui.tab_panel(positions_tab):
                refresh_positions = position_directory(journal, call, next(iter(organizations), None),
                                                       organizations=organizations, on_saved=refresh_employees)
            with ui.tab_panel(history_tab):
                with ui.row().classes("rag-page-tools"):
                    ui.button("Обновить историю", icon="refresh", on_click=refresh_history).props("flat no-caps")
                events = ListTable(columns=columns((("shift_id", "№ смены"), ("action", "Действие"),
                                                     ("author", "Автор"), ("created_at", "Дата и время (UTC)"))),
                                   rows=[], row_key="id", selection="single", pagination=50).classes("w-full").props("flat wrap-cells")
                with events.selection_bar():
                    ui.button("Открыть изменение", icon="history", on_click=show_event).props("no-caps")
                events.on_edit(show_event)
        tabs.on_value_change(switch_tab)
    dialog.open()
    await refresh_references()
    await refresh_employees()
    return dialog


def _month_sheet_rows(people, split):
    rows = []
    for key, person in sorted(people.items(), key=lambda pair: pair[1]["name"].casefold()):
        parts = sorted(person["shifts"].items()) if split else [(0, person)]
        for number, part in parts:
            if exits := part.get("exits"):
                entries = [f'{d:02} · {n}-я {"✓" if approved else "○"}' for d, n, approved in sorted(exits)]
                rows.append(dict(key=f"{key}:{number}:exit", employee=key, name=person["name"],
                                 shift=f"{number}-я" if number else "", kind="Выход без часов",
                                 days=", ".join(entries), minutes=0, approved=0, hours="—", confirmed="—",
                                 exits=len(exits), confirmed_exits=sum(int(e[2]) for e in exits)))
            for code, item in [("work", part), *part["other"].items()]:
                if not item["minutes"]:
                    continue
                entries = [f'{d:02} · {m//60}:{m%60:02}' for d, m in item["days"].items()]
                rows.append(dict(key=f"{key}:{number}:{code}", employee=key, name=person["name"],
                                 shift=f"{number}-я" if number else "", kind=item.get("label", "Работа"),
                                 days=", ".join(entries), minutes=item["minutes"], approved=item["approved"],
                                 hours=f'{item["minutes"]/60:g}', confirmed=f'{item["approved"]/60:g}'))
    return rows


async def show_month_sheet(journal, call, report, *, refresh_payroll_journal=None):
    if journal is None:
        return

    async def open_salary_sheet():
        from .salary_timesheet import show_salary_timesheet

        when = month.value
        try:
            if not when:
                raise ValueError("Выберите месяц табеля")
            organizations = await call(MonthlyPayroll(journal).organizations)
            if not organizations:
                raise PermissionError("Нет доступа к расчёту зарплаты")
            if len(organizations) > 1:
                with ui.dialog() as picker, ui.card().classes("w-full max-w-sm"):
                    ui.label("Табель окладников").classes("text-lg")
                    org = ui.select(organizations, label="Организация журнала").classes("w-full")
                    with ui.row().classes("w-full justify-end"):
                        ui.button("Отмена", on_click=picker.close).props("flat no-caps")
                        ui.button("Открыть", on_click=lambda: picker.submit(org.value)).props("no-caps").bind_enabled_from(
                            org, "value", backward=bool)
                scope = await picker
                picker.delete()
                if not scope:
                    return
            else:
                scope = next(iter(organizations))
            await show_salary_timesheet(journal, call, report, scope, when)
            if not table.is_deleted:
                await refresh()
                await refresh_payroll_journal(keep_selected=True)
        except Exception as exc:
            report(exc)

    people = {}
    with ui.dialog() as dialog, ui.card().style("width: min(96vw, 1380px); max-width: 96vw"):
        with ui.row().classes("rag-page-heading"):
            ui.label("Табель фактической работы").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        with ui.row().classes("rag-page-tools"):
            month = ui.input("Месяц",value=date.today().strftime("%Y-%m")).props("type=month")
            split = ui.switch("По сменам", value=True)
            attendance = ui.checkbox("Только явки без техники")
            if refresh_payroll_journal:
                ui.button("Табель окладников", icon="calendar_month", on_click=open_salary_sheet).props("no-caps")
        summary = ui.label().classes("rag-meta")

        def columns():
            fields = (("name", "Сотрудник"), ("shift", "Смена"), ("kind", "Вид времени"),
                      ("days", "Дни и часы"), ("hours", "Часы"), ("confirmed", "Подтверждено, ч"))
            return [dict(name=k, label=label, field=k, align="left",
                         style="min-width: 240px; width: 44%" if k == "days" else "")
                    for k, label in fields if k != "shift" or split.value]

        table = ListTable(columns=columns(), rows=[], row_key="key", pagination=25).props("flat wrap-cells")
        table.add_slot("body-cell-days", """
            <q-td :props="props">
              <span v-for="entry in props.value.split(', ')" :key="entry"
                    class="inline-flex items-center gap-1 mr-2 my-0.5 whitespace-nowrap tabular-nums">
                <span style="color:var(--rag-muted)">{{entry.slice(0, 2)}} ·</span>
                <span>{{entry.slice(5)}}</span>
              </span>
            </q-td>""")

        def summarize():
            rows = table.filtered_rows
            minutes = sum(r["minutes"] for r in rows)
            approved = sum(r["approved"] for r in rows)
            exits = sum(r.get("exits", 0) for r in rows)
            confirmed = sum(r.get("confirmed_exits", 0) for r in rows)
            summary.set_text(f'Сотрудников {len({r["employee"] for r in rows})} · Всего {minutes//60}:{minutes%60:02}'
                             f' · Подтверждено {approved//60}:{approved%60:02}'
                             + (f' · Выходы без часов {exits}, подтверждено {confirmed}' if exits else ""))

        def render():
            table.rows = _month_sheet_rows(people, split.value)
            summarize()

        def change_view():
            table.columns = columns()
            render()

        async def refresh():
            nonlocal people
            request = month.value, attendance.value
            try:
                loaded = await call(journal.month_sheet, request[0], attendance_only=request[1])
            except Exception as exc:
                if request != (month.value, attendance.value):
                    return
                loaded = {}
                report(exc)
            if request == (month.value, attendance.value):
                people = loaded
                render()

        table.on_filter_change(summarize)
        split.on_value_change(change_view)
        month.on_value_change(refresh)
        attendance.on_value_change(refresh)
    dialog.open()
    await refresh()
