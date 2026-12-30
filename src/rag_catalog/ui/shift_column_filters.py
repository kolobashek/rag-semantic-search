"""One transient filter menu at the active shift journal header."""

from datetime import date
from decimal import Decimal, InvalidOperation

from nicegui import ui
from nicegui.element import Element

from rag_catalog.core.driver_groups import NO_GROUP
from rag_catalog.core.work_shifts import REVIEW_LABELS, STATUS_LABELS, _minutes

_EMPTY = {"workplace": "Без объекта", "organization": "Без организации",
          "equipment": "Без техники", "partner": "Без контрагента"}
_MODES = {"": "Все смены", "full": "Полные", "partial": "Неполные",
          "exact": "Ровно по норме", "over": "Сверх нормы"}
_TIME = {"hours", "repair", "breaks", "extra_time"}
_WEIGHT = {"tonnes", "unloaded_tonnes"}
_NUMERIC = _TIME | _WEIGHT | {"trips"}
_FIELDS = {"employee_name": "employee", "status_label": "status", "waybill_number": "waybill_query",
           "conflict": "has_conflict"}
_DEFAULTS = dict.fromkeys(_EMPTY) | dict(employee="", driver_group="", status="", review="", waybill_query="", has_waybill=None,
                                       work_hours="", norm_minutes=660, shift_number=None, has_conflict=None)
_SEARCHABLE = {*_EMPTY, "employee_name", "driver_group"}


def _valid_bounds(key, pair):
    if not isinstance(pair, (list, tuple)) or len(pair) != 2:
        return False
    maximum = 1440 if key in _TIME else 2**63 - 1
    if any(n is not None and (type(n) is not int or not 0 <= n <= maximum) for n in pair):
        return False
    low, high = pair
    return (low is not None or high is not None) and (low is None or high is None or low <= high)


def restored_filters(saved, users, admin):
    values = dict(_DEFAULTS, ranges={})
    for key in (*_EMPTY, "waybill_query"):
        value = saved.get(key)
        if isinstance(value, str) and len(value) <= 200:
            values[key] = value
    if admin and isinstance(saved.get("employee"), str) and saved["employee"] in users:
        values["employee"] = saved["employee"]
    if admin and isinstance(saved.get("driver_group"), str) and len(saved["driver_group"]) <= 200:
        values["driver_group"] = saved["driver_group"]
    if admin and isinstance(saved.get("review"), str) and saved["review"] in REVIEW_LABELS:
        values["review"] = saved["review"]
    if type(saved.get("has_waybill")) is bool and (saved["has_waybill"] or not values["waybill_query"]):
        values["has_waybill"] = saved["has_waybill"]
    for key, choices in (("status", STATUS_LABELS), ("work_hours", _MODES)):
        if isinstance(saved.get(key), str) and saved[key] in choices:
            values[key] = saved[key]
    for key, limit in (("norm_minutes", 1440), ("shift_number", 3)):
        if type(saved.get(key)) is int and 1 <= saved[key] <= limit:
            values[key] = saved[key]
    if type(saved.get("has_conflict")) is bool:
        values["has_conflict"] = saved["has_conflict"]
    ranges = saved.get("ranges")
    if isinstance(ranges, dict):
        values["ranges"] = {k: list(v) for k, v in ranges.items() if k in _NUMERIC and _valid_bounds(k, v)}
        if "hours" in values["ranges"]:
            values["work_hours"] = ""
    return values


def journal_choices(result, values, users, admin):
    choices = {"status_label": STATUS_LABELS, "shift_number": {i: f"Смена {i}" for i in range(1, 4)},
               "conflict": {True: "Есть пересечения", False: "Без пересечений"}}
    if admin:
        choices["employee_name"] = dict(sorted(users.items(), key=lambda p: p[1].casefold().replace("ё", "е")))
        groups = {NO_GROUP: "Без должности", **result["driver_group_options"]}
        if values["driver_group"]:
            groups.setdefault(values["driver_group"], "Недоступная должность")
        choices["driver_group"] = groups
    for key, empty in _EMPTY.items():
        options = dict(result["equipment_options"]) if key == "equipment" else {v: v for v in result[key + "s"]}
        if values[key] is not None:
            options.setdefault(values[key], values[key])
        if "" in options:
            options[""] = empty
        choices[key] = options
    return choices


def _display(key, n):
    if n is None:
        return ""
    if key in _TIME:
        return f"{n // 60}:{n % 60:02}"
    if key in _WEIGHT:
        return f"{n // 1000},{n % 1000:03}".rstrip("0").rstrip(",")
    return str(n)


def _parse_bound(key, text):
    text = (text or "").strip().replace(",", ".")
    if not text:
        return None
    if key in _TIME:
        if ":" not in text:
            return _minutes(text)
        parts = text.split(":")
        if len(parts) != 2 or not all(p.isdecimal() for p in parts) or int(parts[1]) >= 60:
            raise ValueError("Введите время в формате ч:мин, например 8:30.")
        return int(parts[0]) * 60 + int(parts[1])
    try:
        n = Decimal(text)
    except InvalidOperation:
        raise ValueError("Введите число.") from None
    if not n.is_finite() or not 0 <= n < 2**63:
        raise ValueError("Введите неотрицательное число.")
    if key in _WEIGHT:
        n *= 1000
    if n != n.to_integral_value():
        raise ValueError("Введите целое число рейсов." if key == "trips" else "Укажите вес с точностью до 0,001 т.")
    return int(n)


def active_filters(values, choices, labels):
    active = {}
    for key, options in choices.items():
        field = _FIELDS.get(key, key)
        if values[field] != _DEFAULTS[field]:
            active[key] = options.get(values[field], str(values[field]))
    if values["review"]:
        active["status_label"] = " · ".join(filter(None, (active.get("status_label"), REVIEW_LABELS[values["review"]])))
    if values["waybill_query"]:
        active["waybill_number"] = "Путевой лист № " + values["waybill_query"]
    elif values["has_waybill"] is not None:
        active["waybill_number"] = "Путевой лист: " + ("с номером" if values["has_waybill"] else "без номера")
    if values["work_hours"]:
        mode = values["work_hours"]
        op = {"full": "≥", "partial": "<", "over": ">", "exact": "="}[mode]
        active["hours"] = f'{_MODES[mode]} (работа {op} {_display("hours", values["norm_minutes"])})'
    for key, (low, high) in values["ranges"].items():
        bounds = [word + _display(key, n) for word, n in (("от ", low), ("до ", high)) if n is not None]
        active[key] = labels[key].split(",")[0] + " " + " ".join(bounds)
    return active


def _count_text(data, key, value):
    if data is None:
        return "…"
    if key not in data:
        return "—"
    return str(data[key].get(value, 0))


def compact_text(value):
    return "".join(str(value).casefold().replace("ё", "е").split())


def _choice_list(key, label, options, current, select, *, counts=None, owner=None, numbers=None):
    buttons = {}
    badges = {}

    def update_counts(data):
        for value, badge in badges.items():
            badge.set_text(_count_text(data, key, value))

    if counts:
        counts.watch(owner, update_counts)

    limit = 60

    def more():
        nonlocal limit
        limit += 60
        redraw()

    def redraw():
        query = compact_text(search.value or "") if search else ""
        matches = [k for k, v in options.items() if query in compact_text(v)]
        visible = set(matches[:limit])
        # Preserve event targets if the user picks a value while search input is arriving.
        for value, item in buttons.items():
            item.set_visibility(value in visible)
        with items:
            for index, value in enumerate(matches[:limit]):
                if value not in buttons:
                    item = ui.button(options[value], on_click=lambda v=value: select(v), color=None).props(
                        'flat no-caps role=option align=left').classes("w-full text-left")
                    item.props["aria-selected"] = "true" if current == value else "false"
                    if counts or numbers is not None:
                        item.classes("rag-counted-option")
                        with item:
                            number = str(numbers.get(value, 0)) if numbers is not None else _count_text(counts.data, key, value)
                            badges[value] = ui.label(number).classes(
                                "rag-filter-count").props("aria-hidden=true")
                    buttons[value] = item
                buttons[value].style(f"order:{index}")
        empty.set_text("" if matches else ("Сотрудник не найден" if key == "employee_name" else "Нет подходящих значений"))
        empty.set_visibility(not matches)
        next_page.set_visibility(len(matches) > limit)

    search = None
    if numbers is not None or key in _SEARCHABLE:
        search = ui.input(label, placeholder="Поиск", on_change=redraw).props(
            "outlined dense stack-label autofocus clearable").classes("w-full")
    if numbers is None and key in ("status_label", "review"):
        items = ui.grid(columns=2).classes("w-full gap-0")
    else:
        items = ui.column().classes("w-full gap-0 overflow-auto").style("max-height: min(300px, 42dvh)")
    items.props("role=listbox")
    if search is None:
        items.props["aria-label"] = label
    empty = ui.label().classes("text-sm p-2")
    next_page = ui.button("Показать ещё", on_click=more).props("flat dense no-caps")
    redraw()


def _range_inputs(key, values):
    fields = []
    mode = norm = None
    if key == "hours":
        initial = "range" if key in values["ranges"] else values["work_hours"]
        mode = ui.select({**_MODES, "range": "Диапазон"}, value=initial, label="Рабочее время").props(
            "dense outlined").classes("w-full")
        norm = ui.number("Норма, ч", value=values["norm_minutes"] / 60, min=1 / 60, max=24, step=0.5).props(
            "dense outlined").classes("w-full")
        norm.bind_visibility_from(mode, "value", backward=lambda v: v not in ("", "range"))
        ui.label("Полная смена — от нормы часов работы, без ремонта и перерывов.").classes(
            "rag-meta").bind_visibility_from(mode, "value", backward=lambda v: v not in ("", "range"))
    with ui.column().classes("w-full gap-1") as limits:
        ui.label("Часы и минуты, например 8:30" if key in _TIME else
                 "Масса в тоннах" if key in _WEIGHT else "Число рейсов").classes("rag-meta")
        with ui.row().classes("w-full gap-2 flex-nowrap"):
            for name, value in zip(("От", "До"), values["ranges"].get(key, [None, None])):
                fields.append(ui.input(name, value=_display(key, value)).props(
                    "dense outlined clearable maxlength=20").classes("min-w-0 grow"))
    if mode:
        limits.bind_visibility_from(mode, "value", value="range")

    def read():
        changes = {}
        if mode and mode.value != "range":
            minutes = _minutes(norm.value) if mode.value else values["norm_minutes"]
            if not minutes:
                raise ValueError("Укажите норму работы от 1 минуты до 24 часов.")
            changes.update(work_hours=mode.value, norm_minutes=minutes)
            pair = [None, None]
        else:
            if mode:
                changes["work_hours"] = ""
            pair = [_parse_bound(key, field.value) for field in fields]
        ranges = dict(values["ranges"])
        if pair == [None, None]:
            ranges.pop(key, None)
        elif _valid_bounds(key, pair):
            ranges[key] = pair
        else:
            raise ValueError("Проверьте границы диапазона и их порядок.")
        return dict(changes, ranges=ranges)
    return read


def clear_column(key, values):
    """Clear just one visible condition, including its associated range or mode."""
    if key == "work_date":
        return {"dates": None}
    if key == "status_label":
        return {"status": "", "review": ""}
    if key == "waybill_number":
        return {"waybill_query": "", "has_waybill": None}
    if key in _NUMERIC:
        patch = {"ranges": {k: v for k, v in values["ranges"].items() if k != key}}
        if key == "hours":
            patch["work_hours"] = ""
        return patch
    field = _FIELDS.get(key, key)
    return {field: _DEFAULTS[field]}


class _CountedOption(Element, component="static/shift_filter_option.js"):
    """Update only the slot. Replacing select.options would clear an in-progress search."""


def journal_filter_dialog(values, choices, labels, change, reset, *, admin, counts):
    """Edit frequent conditions together. Leave specialised numeric filters intact."""
    controls = {}
    counted = {}

    def show_counts(data):
        for key, option in counted.items():
            option.props["counts"] = [_count_text(data, key, value) for value in choices[key]]

    def changes():
        patch = {key: control.value if control.value is not None else _DEFAULTS[key]
                 for key, control in controls.items()}
        patch["waybill_query"] = "" if patch["has_waybill"] is False else (number.value or "").strip()
        return patch

    async def apply():
        patch = changes()
        dialog.close()
        await change(patch)

    async def clear():
        dialog.close()
        await reset()

    with ui.dialog() as dialog, ui.card().classes("rag-journal-panel w-full max-w-xl"):
        with ui.row().classes("items-center w-full"):
            ui.label("Фильтры журнала").classes("text-lg font-semibold mr-auto")
            ui.button(icon="close", on_click=dialog.close).props('flat round dense aria-label="Закрыть фильтры"')
        with ui.element("div").classes("grid grid-cols-1 sm:grid-cols-2 gap-3 w-full overflow-auto p-1"):
            for key in ("workplace", "employee_name", "equipment", "driver_group", "organization", "partner", "status_label",
                        "shift_number", "conflict"):
                if key in ("employee_name", "driver_group") and not admin:
                    continue
                field = _FIELDS.get(key, key)
                options = choices[key]
                initial = values[field] if values[field] in options else None
                controls[field] = ui.select(options, label=labels[key], value=initial, clearable=True,
                                            with_input=key in _SEARCHABLE).props(
                    "dense outlined").classes("min-w-0 w-full")
                if key != "conflict":
                    with controls[field].add_slot("option"):
                        counted[key] = _CountedOption().props(":scope=props")
            if admin:
                controls["review"] = ui.select(REVIEW_LABELS, label="Замечания",
                    value=values["review"] or None, clearable=True).props("dense outlined").classes("min-w-0 w-full")
            controls["has_waybill"] = ui.select({True: "С номером", False: "Без номера"}, label="Путевой лист",
                value=values["has_waybill"], clearable=True).props("dense outlined").classes("min-w-0 w-full")
            number = ui.input("№ путевого листа", value=values["waybill_query"], placeholder="Номер или его часть").props(
                "dense outlined stack-label clearable maxlength=200").classes("w-full min-w-0")
            number.bind_enabled_from(controls["has_waybill"], "value", backward=lambda v: v is not False)
        with ui.row().classes("items-center justify-between w-full gap-2"):
            ui.button("Снять все условия", icon="filter_alt_off", on_click=clear).props("flat no-caps")
            ui.button("Применить фильтры", icon="filter_alt", on_click=apply).props("no-caps")
    preview = counts.preview(dialog, show_counts)
    for control in (*controls.values(), number):
        control.on_value_change(lambda: preview({**values, **changes()}))
    dialog.on("hide", dialog.delete)
    dialog.open()


def column_menu(key, title, values, choices, dates, change, *, admin, counts, target=None):
    """Keep edits local until a choice or Apply. Escape and outside clicks discard them."""
    field = _FIELDS.get(key, key)

    async def commit(patch):
        if not menu.is_deleted:
            menu.close()
            await change(patch)

    async def reset():
        await commit(clear_column(key, values))

    async def apply():
        try:
            patch = read()
        except ValueError as exc:
            warning.set_text(str(exc))
            warning.set_visibility(True)
            return
        await commit(patch)

    target = target or f"#shift-filter-{key}"
    with ui.menu(value=True).props(
            f'no-parent-event target="{target}" anchor="bottom left" self="top left" :transition-duration=0').classes(
                "rag-column-filter") as menu:
        with ui.column().classes("w-full gap-1 p-2" if key == "status_label" else "w-full gap-2 p-3"):
            with ui.row().classes("w-full items-center gap-1"):
                ui.icon("filter_alt", color="primary", size="18px")
                ui.label(title).classes("font-semibold mr-auto")
                ui.button(icon="close", on_click=menu.close).props('flat round dense aria-label="Закрыть фильтр"')
            read = None
            if key == "status_label":
                _choice_list(key, title, {"": "Все статусы", **choices[key]}, values["status"],
                             lambda v: commit({"status": v}), counts=counts, owner=menu)
                if admin:
                    ui.separator()
                    ui.label("Замечания").classes("font-semibold")
                    _choice_list("review", "Замечания", {"": "Любые", **REVIEW_LABELS}, values["review"],
                                 lambda v: commit({"review": v}))
            elif key in choices:
                _choice_list(key, title, choices[key], values[field], lambda v: commit({field: v}),
                             counts=counts if key != "conflict" else None, owner=menu)
            elif key == "work_date":
                with ui.row().classes("w-full gap-2 flex-nowrap"):
                    first, last = [ui.input(name, value=value).props("type=date outlined stack-label dense").classes(
                        "grow min-w-0") for name, value in zip(("С", "По"), dates)]

                def read():
                    try:
                        a, b = date.fromisoformat(first.value), date.fromisoformat(last.value)
                        if a > b:
                            raise ValueError
                    except (ValueError, TypeError):
                        raise ValueError("Укажите начальную и конечную даты по порядку.") from None
                    return {"dates": (a.isoformat(), b.isoformat())}
            elif key == "waybill_number":
                presence = ui.toggle({"all": "Все", "yes": "С номером", "no": "Без номера"},
                                     value={None: "all", True: "yes", False: "no"}[values["has_waybill"]]).props(
                    "no-caps dense spread").classes("w-full")
                number = ui.input("№ путевого листа", value=values[field], placeholder="Номер или его часть").props(
                    "dense outlined stack-label clearable autofocus maxlength=200").classes("w-full")
                number.bind_enabled_from(presence, "value", backward=lambda v: v != "no")

                def read():
                    query = "" if presence.value == "no" else (number.value or "").strip()
                    return {field: query, "has_waybill": {"all": None, "yes": True, "no": False}[presence.value]}
            elif key in _NUMERIC:
                read = _range_inputs(key, values)
            warning = ui.label().classes("text-negative text-sm")
            warning.set_visibility(False)
            with ui.row().classes("w-full items-center justify-between"):
                ui.button("Сбросить", icon="filter_alt_off", on_click=reset).props("flat dense no-caps")
                if read:
                    ui.button("Применить", on_click=apply).props("no-caps")
                    menu.on("keydown.enter", apply, js_handler="e => { if(e.target.tagName === 'INPUT' && e.target.getAttribute('role') !== 'combobox') emit() }")
    menu.on("hide", menu.delete)
