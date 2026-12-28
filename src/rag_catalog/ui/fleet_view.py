"""Fleet register, including a restricted status-only view for dispatchers."""

import logging
from datetime import date, datetime
from decimal import Decimal

from nicegui import run, ui

from rag_catalog.core import fleet_specs
from rag_catalog.core.fleet import ANSWERS, DEADLINES, DEALS, KINDS, RISKS, SCAN_TYPES, FleetRegister
from rag_catalog.core.shift_attachments import MAX_FILE_BYTES

from .list_table import ListTable
from .work_shifts_admin import equipment_fields, load_shift_journal

_CARD_STYLE = "background:var(--rag-surface-strong) !important; overflow-wrap:anywhere;"


def _date(value):
    return date.fromisoformat(value).strftime("%d.%m.%Y") if value else "Нет данных"


def _stamp(item):
    stamp = datetime.fromisoformat(item["created_at"]).astimezone()
    return f"{item['author']} · {stamp:%d.%m.%Y %H:%M}"


def _error(exc):
    if isinstance(exc, (ValueError, PermissionError)):
        ui.notify(str(exc), type="warning")
    else:
        logging.getLogger(__name__).error("Fleet operation failed: %s", type(exc).__name__)
        ui.notify("Операция не выполнена. Обновите карточку и повторите.", type="negative")


def _caption(item):
    number = " № " + item["number"] if item.get("number") else ""
    if not item["day"] and item["kind"] in DEADLINES:
        return KINDS[item["kind"]] + number
    return f"{_date(item['day'])} · {KINDS[item['kind']]}{number}"


def _description(item):
    words = [item["party"], item["plate"]]
    if item["kind"] in DEALS:
        words = [f"{item['party']} → {item['buyer']}",
                 f"{Decimal(item['kopecks']) / 100:,.2f} ₽".replace(",", " ").replace(".", ",")]
    if item["due"]:
        words.append(("Следующий: " if item["kind"] == "inspection" else "По ") + _date(item["due"]))
    if item["kind"] == "review":
        words = [f"{title}: {ANSWERS[item[key]].lower()}" for key, title in RISKS.items()]
        words.append("Подтверждено" if item["confirmed"] else "Не подтверждено")
    return " · ".join(filter(None, words))


def _editor(machine, save, row=None, kind="register"):
    source = row or {}
    with ui.dialog() as dialog, ui.card().classes("w-full gap-3").style(_CARD_STYLE + "max-width:580px"):
        ui.label("Исправление записи" if row else "Новая запись").classes("text-lg font-semibold")
        ui.label(machine["name"]).classes("break-words w-full")
        category = ui.select(KINDS, value=source.get("kind", kind), label="Событие").classes("w-full")
        if row:
            category.disable()
        day_label = "Дата события"
        if row and row["kind"] in DEADLINES:
            day_label = "Дата прохождения ТО" if row["kind"] == "inspection" else "Начало действия полиса"
            if not row["day"]:
                day_label += " (необязательно)"
        day = ui.input(day_label, value=source.get("day", date.today().isoformat())).props(
            "type=date stack-label").classes("w-full")
        area = ui.column().classes("w-full gap-2")
        fields = {}

        def display():
            fields.clear()
            area.clear()
            key = category.value
            with area:
                def field(name, label):
                    fields[name] = ui.input(label, value=source.get(name, "")).classes("w-full")
                if key == "review":
                    ui.label("Собственник: " + (machine["owner"] or "не указан")).classes("font-medium")
                    for name, label in RISKS.items():
                        fields[name] = ui.select(ANSWERS, value=source.get(name, "unknown"),
                                                 label=label).classes("w-full")
                    fields["confirmed"] = ui.checkbox("Документы и право на продажу проверены",
                                                       value=bool(source.get("confirmed")))
                else:
                    party = {"owner": "Собственник", "register": "На кого зарегистрирована",
                             "transfer": "На кого переоформлена", "inspection": "Кто прошёл техосмотр",
                             "osago": "Страховая компания", "kasko": "Страховая компания",
                             "document": "Название документа", "passport": "VIN / заводской номер"}
                    if key in DEALS:
                        field("party", "Продавец")
                        field("buyer", "Покупатель")
                        price = Decimal(source["kopecks"]) / 100 if source.get("kopecks") else ""
                        fields["price"] = ui.input("Стоимость, ₽", value=str(price)).props(
                            "inputmode=decimal").classes("w-full")
                    elif key in party:
                        field("party", party[key])
                    if key in ("register", "transfer", "remove"):
                        field("plate", "Госномер по документу")
                    field("number", "Номер договора" if key in DEALS else "Серия и номер документа")
                    if key in DEADLINES:
                        label = "Следующий техосмотр" if key == "inspection" else "Полис действует по"
                        fields["due"] = ui.input(label, value=source.get("due", "")).props(
                            "type=date stack-label").classes("w-full")
                fields["note"] = ui.textarea("Основание проверки" if key == "review" else "Примечание",
                                              value=source.get("note", "")).props("autogrow").classes("w-full")

        category.on_value_change(display)
        display()

        async def submit(scan):
            payload = {name: field.value for name, field in fields.items()}
            payload.update(day=day.value, kind=category.value)
            for button in buttons:
                button.disable()
            try:
                await save(payload, source.get("id"), scan)
                dialog.close()
            except Exception as exc:
                _error(exc)
            finally:
                for button in buttons:
                    if not button.is_deleted:
                        button.enable()

        with ui.row().classes("w-full justify-end items-center"):
            ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
            buttons = [ui.button("Сохранить и приложить скан", icon="attach_file",
                                 on_click=lambda: submit(True)).props("flat no-caps"),
                       ui.button("Сохранить", icon="save", on_click=lambda: submit(False)).props("no-caps")]
    dialog.on("hide", dialog.delete)
    dialog.open()


def _specification_fields(source):
    values = source.get("specifications", {})
    fields, custom = {}, []
    if source.get("passport_identifier"):
        ui.label(f'{fleet_specs.PASSPORT_LABEL}: {source["passport_identifier"]}').classes("break-all")
    for group, definitions in fleet_specs.GROUPS.items():
        ui.label(group).classes("font-semibold")
        with ui.element("div").classes("grid w-full gap-3").style(
                "grid-template-columns:repeat(auto-fit,minmax(min(240px,100%),1fr))"):
            for key, label, unit in definitions:
                value = values.get(key, "")
                field = ui.input(label, value=value.replace(".", ",") if unit else value).classes(
                    "min-w-0 w-full").props("outlined dense stack-label")
                if unit:
                    field.props(f'inputmode=decimal suffix="{unit}"')
                elif key == "year":
                    field.props("inputmode=numeric maxlength=4")
                else:
                    field.props("maxlength=120")
                fields[key] = field

    ui.label("Свои характеристики").classes("font-semibold")
    area = ui.column().classes("w-full gap-3")

    def add(item=None):
        if len(custom) >= fleet_specs.MAX_CUSTOM:
            ui.notify(f"Можно добавить до {fleet_specs.MAX_CUSTOM} характеристик", type="warning")
            return
        item = item or {}
        with area, ui.row().classes("w-full items-center gap-2") as line:
            inputs = {}
            for key, label, length, size in (("name", "Название", 80, "200px"), ("value", "Значение", 200, "128px"),
                                             ("unit", "Ед. изм.", 24, "86px")):
                inputs[key] = ui.input(label, value=item.get(key, "")).props(
                    f"outlined dense stack-label maxlength={length}").classes("min-w-0").style(f"flex:1 1 {size}")

            def remove():
                custom.remove(inputs)
                line.delete()

            ui.button(icon="delete_outline", on_click=remove).props(
                'flat round dense aria-label="Убрать характеристику"').tooltip("Убрать характеристику")
            custom.append(inputs)
        if not item:
            inputs["name"].run_method("focus")

    for item in values.get("custom", []):
        add(item)
    ui.button("Добавить характеристику", icon="add", on_click=lambda: add()).props("flat no-caps")

    def read():
        return {**{k: field.value for k, field in fields.items()},
                "custom": [{k: field.value for k, field in row.items()} for row in custom]}
    return read


def _show_specifications(data, edit):
    specs = data["specifications"]
    with ui.expansion("Характеристики", icon="straighten").classes("w-full"):
        if data["passport_identifier"]:
            ui.label(f'{fleet_specs.PASSPORT_LABEL}: {data["passport_identifier"]}').classes("break-all")
        groups = {title: [(label, specs[k].replace(".", ",") if unit else specs[k], unit)
                          for k, label, unit in definitions if k in specs]
                  for title, definitions in fleet_specs.GROUPS.items()}
        groups["Свои характеристики"] = [(r["name"], r["value"], r["unit"]) for r in specs.get("custom", [])]
        for title, items in groups.items():
            if not items:
                continue
            ui.label(title).classes("font-semibold")
            with ui.element("div").classes("grid grid-cols-2 w-full gap-x-3 gap-y-1").style("overflow-wrap:anywhere"):
                for label, value, unit in items:
                    ui.label(label).classes("rag-meta")
                    ui.label(f"{value} {unit}".strip()).classes("font-medium")
        if data["specifications_stamp"]:
            ui.label(_stamp(data["specifications_stamp"])).classes("rag-meta text-xs")
        ui.button("Изменить характеристики" if specs else "Заполнить характеристики",
                  icon="edit", on_click=edit).props("flat no-caps")


def _machine_editor(store, token, organizations, on_saved, row=None, *, show_specs=False):
    source = row or {}
    with ui.dialog() as dialog, ui.card().classes("w-full gap-3").style(
            _CARD_STYLE + "max-width:650px;max-height:90dvh;flex-wrap:nowrap"):
        ui.label(source.get("name") or "Новая машина").classes("text-lg font-semibold break-words")
        scope = source.get("organization_id") or next(iter(organizations), None)
        org = None
        with ui.tabs().props("dense no-caps").classes("w-full shrink-0 rag-fleet-tabs") as tabs:
            main = ui.tab("Основное")
            specs = ui.tab("Характеристики")
        with ui.tab_panels(tabs, value=specs if show_specs else main).classes(
                "w-full bg-transparent min-h-0 overflow-y-auto").props("keep-alive"):
            with ui.tab_panel(main).classes("px-1 gap-3"):
                if not row and len(organizations) > 1:
                    org = ui.select(organizations, label="Журнал").classes("w-full")
                name = ui.input("Марка и модель", value=source.get("equipment_name") or source.get("name", "")).props(
                    "maxlength=200").classes("w-full")
                read_equipment = equipment_fields(source)
            with ui.tab_panel(specs).classes("px-1 gap-3"):
                read_specs = _specification_fields(source)

        async def submit():
            button.disable()
            try:
                organization = org.value if org is not None else scope
                if not organization:
                    tabs.set_value(main)
                    raise ValueError("Выберите журнал.")
                if not (name.value or "").strip():
                    tabs.set_value(main)
                    raise ValueError("Укажите марку и модель техники.")
                try:
                    values = fleet_specs.normalize(read_specs())
                except ValueError:
                    tabs.set_value(specs)
                    raise
                await run.io_bound(store.save_machine, token, organization_id=organization, name=name.value,
                                   record_id=source.get("id"), revision=source.get("revision"),
                                   specifications=values, **read_equipment())
                dialog.close()
                ui.notify("Карточка сохранена", type="positive", position="top", timeout=1800)
                await on_saved()
            except Exception as exc:
                _error(exc)
            finally:
                if not button.is_deleted:
                    button.enable()

        with ui.row().classes("w-full justify-end items-center shrink-0 gap-2"):
            ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
            button = ui.button("Сохранить", icon="save", on_click=submit).props("no-caps")
    dialog.on("hide", dialog.delete)
    dialog.open()


async def _card(store, token, mid, refresh):
    async def load():
        return await run.io_bound(store.detail, token, mid)

    machine = await load()
    with ui.dialog() as dialog, ui.card().classes("w-full gap-3").style(_CARD_STYLE + "max-width:850px"):
        with ui.row().classes("items-center w-full"):
            title = ui.label(machine["name"]).classes("text-lg font-semibold flex-1 min-w-0 break-words")
            ui.button(icon="close", on_click=dialog.close).props("flat dense round").tooltip("Закрыть")
        body = ui.column().classes("w-full gap-3")

    async def save(payload, previous, scan):
        key = await run.io_bound(store.record, token, mid, payload, previous=previous)
        ui.notify("Запись сохранена", type="positive")
        try:
            draw(await load(), key if scan else None)
            await refresh()
        except Exception as exc:
            dialog.close()
            _error(exc)

    async def reload_card():
        draw(await load())
        await refresh()

    def draw(data, selected=None):
        if body.is_deleted:
            return
        title.set_text(data["name"])
        body.clear()
        with body:
            with ui.row().classes("w-full items-center gap-2"):
                if data["working_name"]:
                    ui.label(data["working_name"]).classes("font-medium break-words min-w-0")
                ui.space()
                ui.button("Изменить карточку", icon="edit",
                          on_click=lambda: _machine_editor(store, token, {}, reload_card, data)).props("outline no-caps")
            _show_specifications(data, lambda: _machine_editor(store, token, {}, reload_card, data, show_specs=True))
            if data["former_names"]:
                with ui.expansion("Прежние наименования и номера", icon="history").classes("w-full"):
                    for item in data["former_names"]:
                        ui.label(item["name"]).classes("break-words")
                        ui.label(_stamp(dict(author=item["actor"], created_at=item["changed_at"]))).classes("rag-meta text-xs")
            with ui.row().classes("w-full gap-4"):
                for label, value in (("Собственник", data["owner"]), ("Зарегистрирована на", data["registered_to"]),
                                     ("Регистрация", data["registration"])):
                    with ui.column().classes("gap-1 min-w-0 grow"):
                        ui.label(label).classes("rag-meta text-xs")
                        ui.label(value or "Нет данных").classes("font-semibold break-words")
            with ui.row().classes("items-center w-full gap-2"):
                ui.label("Продажа: " + data["sale_status"]).classes("font-medium")
                if data["checked_on"]:
                    ui.label("Проверка от " + _date(data["checked_on"])).classes("rag-meta")
                ui.space()
                ui.button("Проверить продажу", icon="fact_check",
                          on_click=lambda: _editor(data, save, kind="review")).props("flat no-caps")
            if data["reasons"]:
                ui.label(" · ".join(data["reasons"])).classes("text-sm")
            with ui.row().classes("w-full items-center gap-2"):
                with ui.tabs().props("dense no-caps inline-label").classes("w-64 max-w-full rag-fleet-tabs") as tabs:
                    main = ui.tab("История")
                    scans = ui.tab("Сканы", icon="attach_file")
                ui.space()
                ui.button("Новая запись", icon="add", on_click=lambda: _editor(data, save)).props("no-caps")
            with ui.tab_panels(tabs, value=scans if selected else main).classes("w-full bg-transparent"):
                with ui.tab_panel(main).classes("px-0 gap-2"):
                    def event(item, old=False):
                        with ui.row().classes("w-full items-center gap-2"):
                            with ui.column().classes("flex-1 gap-1 min-w-0 break-words"):
                                ui.label(_caption(item)).classes("font-medium")
                                if text := _description(item):
                                    ui.label(text)
                                if item["note"]:
                                    ui.label(item["note"]).classes("whitespace-pre-wrap")
                                ui.label(_stamp(item)).classes("rag-meta text-xs")
                            if not old:
                                ui.button("Изменить", icon="edit", on_click=lambda: _editor(data, save, item)).props(
                                    "flat dense no-caps").tooltip("Исправить запись")
                        ui.separator()

                    for item in data["entries"]:
                        event(item)
                    if not data["entries"]:
                        ui.label("Записей пока нет").classes("rag-meta")
                    if data["corrections"]:
                        with ui.expansion("Прежние редакции", icon="history").classes("w-full"):
                            for item in data["corrections"]:
                                event(item, True)
                with ui.tab_panel(scans).classes("px-0 gap-2"):
                    if not data["entries"]:
                        ui.button("Добавить документ", icon="post_add",
                                  on_click=lambda: _editor(data, save, kind="document")).props("flat no-caps")
                    else:
                        options = {r["id"]: _caption(r) for r in data["entries"]}
                        entry = ui.select(options, label="К какой записи приложить",
                                          value=selected or next(iter(options))).classes("w-full")

                        async def upload(e):
                            try:
                                key = entry.value
                                if not 0 < e.file.size() <= MAX_FILE_BYTES:
                                    raise ValueError("Скан должен быть не больше 16 МБ")
                                added = await run.io_bound(store.attach, token, mid, key, e.file.name,
                                                           await e.file.read())
                                ui.notify("Скан добавлен" if added else "Этот скан уже прикреплён",
                                          type="positive" if added else "info")
                                render_scans(await load())
                            except Exception as exc:
                                _error(exc)

                        ui.upload(label="Сканы до 16 МБ", on_upload=upload, auto_upload=True,
                                  multiple=True, max_file_size=MAX_FILE_BYTES,
                                  on_rejected=lambda: ui.notify("Выберите PDF, JPG, PNG или TIFF до 16 МБ",
                                                                type="warning")).props(
                            f'flat bordered accept="{",".join(SCAN_TYPES)}"').classes("w-full")
                    files = ui.column().classes("w-full gap-2")

                    async def download(key):
                        try:
                            name, blob = await run.io_bound(store.download, token, mid, key)
                            ui.download(blob, name, media_type="application/octet-stream")
                        except Exception as exc:
                            _error(exc)

                    def render_scans(current):
                        if files.is_deleted:
                            return
                        lookup = {r["id"]: _caption(r) for r in current["entries"]}
                        lookup.update({r["id"]: _caption(r) + " (прежняя редакция)" for r in current["corrections"]})
                        files.clear()
                        with files:
                            for scan in current["scans"]:
                                with ui.row().classes("items-center w-full"):
                                    with ui.column().classes("flex-1 min-w-0 gap-0"):
                                        ui.label(scan["filename"]).classes("font-medium break-all")
                                        ui.label(lookup[scan["entry_id"]]).classes("text-sm")
                                        ui.label(_stamp(scan)).classes("rag-meta text-xs")
                                    ui.button(icon="download", on_click=lambda key=scan["id"]: download(key)).props(
                                        'flat round aria-label="Скачать скан"').tooltip("Скачать скан")

                    render_scans(data)
    draw(machine)
    dialog.on("hide", dialog.delete)
    dialog.open()


def _deadline(day):
    if not day:
        return "", ""
    left = (date.fromisoformat(day) - date.today()).days
    if left < 0:
        return "Просрочено", "text-negative"
    if left <= 30:
        return ("Сегодня" if not left else f"Через {left} дн."), "text-orange-8"
    return "", ""


def render_fleet(state):
    token = state.auth_token
    store = None
    items = []
    organizations = {}
    with ui.column().classes("w-full gap-3 min-w-0"):
        with ui.row().classes("rag-page-heading"):
            ui.label("Техника").classes("rag-page-title")
            counts = ui.label().classes("rag-meta flex-1 min-w-0")
            add = ui.button("Добавить машину", icon="add", on_click=lambda: _machine_editor(
                store, token, organizations, refresh)).props("no-caps")
            add.set_visibility(False)
            ui.button("Обновить", icon="refresh", on_click=lambda: refresh()).props("flat no-caps").tooltip("Обновить технику")
        with ui.row().classes("rag-page-tools"):
            search = ui.input("Техника или номер", on_change=lambda: apply()).props(
                "dense outlined clearable stack-label").classes("grow w-64 max-w-full")
            filters = ui.select({"all": "Все", "late": "Просрочено", "soon": "Срок в ближайшие 30 дней",
                                 "missing": "Нет срока ТО или ОСАГО", "removed": "Снята с учёта",
                                 "registered": "На учёте", "unknown": "Регистрация не указана"},
                                value="all", label="Отбор", on_change=lambda: apply()).props(
                "outlined dense").classes("w-64 max-w-full")
            sales = ui.select(["Все", "Ограничения", "Проверить", "Проверено", "Продана"],
                              value="Все", label="Продажа", on_change=lambda: apply()).props(
                "outlined dense").classes("w-44 max-w-full")
            sales.set_visibility(False)
            archive = ui.checkbox("С архивом", on_change=lambda: apply())
        columns = [dict(name=k, field=k, label=label, align="left", sortable=True) for k, label in (
            ("name", "Техника"), ("registration", "Регистрация"), ("inspection", "Следующее ТО"),
            ("osago", "ОСАГО по"), ("kasko", "КАСКО по"), ("owner", "Собственник"), ("sale_status", "Продажа"))]
        table = ListTable(columns=columns[:5], rows=[], row_key="id", pagination=25).props(
            'flat bordered wrap-cells rows-per-page-label="Строк на странице" '
            'no-data-label="Нет техники по этому отбору"').classes("w-full rag-fleet")
        with table.selection_bar():
            open_button = ui.button("Открыть карточку", icon="edit", on_click=lambda: open_selected()).props("no-caps")
        table.add_slot("body-cell-name", """
            <q-td :props="props" style="min-width:175px;max-width:300px">
              <q-btn v-if="props.row.private" flat no-caps dense color="primary" align="left"
                     class="text-left" :label="props.value" @click="$parent.$emit('open-machine', props.row.id)"/>
              <span v-else>{{ props.value }}</span>
              <div v-if="props.row.working_name" class="text-caption" style="overflow-wrap:anywhere">
                {{ props.row.working_name }}
              </div>
              <div v-if="props.row.archived" class="text-caption">В архиве</div>
            </q-td>""")
        for key in DEADLINES:
            table.add_slot("body-cell-" + key, """
                <q-td :props="props" style="min-width:126px">
                  <div class="fleet-key">{{ props.col.label }}</div>
                  <div>{{ props.value || 'Нет данных' }}</div>
                  <div :class="props.row[props.col.name + '_color']" class="text-caption">
                    {{ props.row[props.col.name + '_label'] }}
                  </div>
                  <div v-if="props.row[props.col.name + '_date']" class="text-caption">
                    {{ props.col.name === 'inspection' ? 'Пройден' : 'С' }}
                    {{ props.row[props.col.name + '_date'].split('-').reverse().join('.') }}
                  </div>
                </q-td>""")
        table.add_slot("body-cell-registration", """
            <q-td :props="props">
              <div class="fleet-key">{{ props.col.label }}</div>
              <div>{{ props.value }}</div>
              <div v-if="props.row.registered_on" class="text-caption">
                {{ props.row.registered_on.split('-').reverse().join('.') }}
              </div>
            </q-td>""")
        for key in ("owner", "sale_status"):
            table.add_slot("body-cell-" + key, """
                <q-td :props="props">
                  <div class="fleet-key">{{ props.col.label }}</div>
                  <div>{{ props.value || 'Нет данных' }}</div>
                </q-td>""")

    def apply():
        def compact(value):
            return "".join(value.casefold().replace("ё", "е").split())

        query = compact(search.value or "")
        rows = []
        for machine in items:
            if machine["archived"] and not archive.value:
                continue
            if query not in compact(machine["name"]) and query not in compact(machine["working_name"]):
                continue
            if sales.value != "Все" and machine.get("sale_status") != sales.value:
                continue
            if not {"all": True, "late": machine["overdue"], "soon": machine["soon"],
                    "missing": not machine["inspection"] or not machine["osago"],
                    "registered": machine["registration"] == "На учёте",
                    "removed": machine["registration"] == "Снята с учёта",
                    "unknown": not machine["registered_on"]}[filters.value]:
                continue
            row = dict(machine)
            for key in DEADLINES:
                row[key + "_label"], row[key + "_color"] = _deadline(row[key])
            rows.append(row)
        table.rows = rows
        update_counts()

    def update_counts():
        rows = table.filtered_rows
        counts.set_text(f"Машин: {len(rows)} · Просрочено: {sum(r['overdue'] for r in rows)} · "
                        f"До 30 дней: {sum(r['soon'] for r in rows)}")

    table.on_filter_change(update_counts)

    async def refresh():
        nonlocal store, organizations
        try:
            if store is None:
                store = await run.io_bound(FleetRegister, await load_shift_journal(state))
            machines = await run.io_bound(store.machines, token)
            organizations = await run.io_bound(store.editable_organizations, token)
            if table.is_deleted:
                return
            items[:] = machines
            add.set_visibility(bool(organizations))
            private = any(m["private"] for m in machines)
            sales.set_visibility(private)
            if not private:
                sales.value = "Все"
            table.set_selection("single" if private else None)
            table.columns = columns if private else columns[:5]
            apply()
        except Exception as exc:
            items.clear()
            if not table.is_deleted:
                add.set_visibility(False)
                apply()
                _error(exc)

    async def open_machine(mid):
        if not any(r["id"] == mid and r["private"] for r in table.props["rows"]):
            return
        try:
            await _card(store, token, int(mid), refresh)
        except Exception as exc:
            _error(exc)

    async def open_selected():
        if table.selected:
            await open_machine(table.selected[0]["id"])

    table.on_select(lambda: open_button.set_enabled(bool(table.selected and table.selected[0]["private"])))
    table.on_edit(open_selected)
    table.on("open-machine", lambda e: open_machine(e.args))
    ui.timer(0, refresh, once=True)
