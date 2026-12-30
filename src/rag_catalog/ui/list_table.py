"""Shared controls for NiceGUI lists with an already authorised set of rows."""

import re
from collections import Counter
from contextlib import contextmanager
from decimal import Decimal

from nicegui import ui
from nicegui.events import TableSelectionEventArguments, handle_event

from .shift_column_filters import _choice_list, compact_text

PAGE_SIZES = (10, 25, 50, 100, 200)
_DATE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})(?=$|[T ])T?")
_LOCAL_DATE = re.compile(r"^(\d{2})\.(\d{2})\.(\d{4})(.*)$")
_NUMBER = re.compile(r"[+-]?\d+(?:[.,]\d+)?")
_DATE_FORMAT = r"""v => typeof v === 'string'
    ? v.replace(/^(\d{4})-(\d{2})-(\d{2})(?=$|[T ])T?/, (match,y,m,d) => d+'.'+m+'.'+y+(match.endsWith('T')?' ':''))
    : v"""


def display(value):
    """Match the visible local date without changing database values or edit callbacks."""
    if value is None:
        return ""
    return _DATE.sub(lambda m: f'{m[3]}.{m[2]}.{m[1]}' + (' ' if m[0].endswith('T') else ''), str(value))


def sort_key(value):
    text = display(value).strip()
    if match := re.fullmatch(r"(\d{2})\.(\d{4})( → .*)?", text):
        return 0, (match[2], match[1], "", "")
    if match := _LOCAL_DATE.fullmatch(text):
        return 0, (match[3], match[2], match[1], match[4])
    number = "".join(text.split())
    if _NUMBER.fullmatch(number):
        return 1, Decimal(number.replace(",", "."))
    return 2, tuple((len(p.lstrip("0")), p.lstrip("0")) if i % 2 else p for i, p in enumerate(re.split(r"(\d+)", compact_text(text))))


_HEADER = """
<q-th :props="props" class="text-left">
  <div class="rag-shift-heading" v-if="props.col.list_controls">
    <button type="button" class="rag-shift-filter" :class="{filtered: props.col.filtered}"
      :id="props.col.anchor" :aria-pressed="props.col.filtered ? 'true' : 'false'"
      :aria-label="'Фильтр: ' + props.col.label" aria-haspopup="menu" data-rag-local
      @click.stop="$parent.$emit('filtercolumn', props.col.name)">
      <span>{{ props.col.label }}</span>
      <q-icon size="14px" :name="props.col.filtered ? 'filter_alt' : 'filter_list'"/>
    </button>
    <button type="button" class="rag-shift-sort" :class="{ordered: props.col.level}"
      :aria-label="'Сортировать: ' + props.col.label" data-rag-local
      @click.stop="$parent.$emit('ordercolumn', props.col.name)">
      <q-icon size="16px" :name="props.col.level ? (props.col.reverse ? 'arrow_downward' : 'arrow_upward') : 'unfold_more'"/>
      <strong v-if="props.col.level">{{ props.col.level }}</strong>
    </button>
  </div>
  <span v-else>{{ props.col.label }}</span>
</q-th>
"""

# Headings are presentation only. Keeping them out of rows preserves row keys,
# pagination, select-all, edit callbacks and filtered payroll totals.
_GROUPED_BODY = """
<q-tr v-if="props.cols[0].groupHeads?.[props.pageIndex]" :key="'group-' + props.pageIndex"
      class="rag-list-group">
  <q-td :colspan="props.cols.length + (props.selected !== undefined ? 1 : 0)" role="rowheader"
        style="background:color-mix(in srgb,var(--rag-action) 9%,var(--rag-surface-strong));height:34px">
    <span class="sticky left-0 inline-flex items-center gap-2 font-semibold"
          style="max-width:calc(100vw - 100px);white-space:normal;overflow-wrap:anywhere">
      {{ props.cols[0].groupHeads[props.pageIndex].label }}
      <q-badge outline style="color:var(--rag-action)">{{ props.cols[0].groupHeads[props.pageIndex].count }}</q-badge>
    </span>
  </q-td>
</q-tr>
<q-tr :props="props" :key="props.key" :class="{selected: props.selected}"
      @dblclick="$parent.$emit('rowDblclick', $event, props.row)">
  <q-td v-if="props.selected !== undefined" auto-width>
    <q-checkbox v-model="props.selected" aria-label="Выбрать строку" />
  </q-td>
  <q-td v-for="col in props.cols" :key="col.name" :props="props"><!-- cells --></q-td>
</q-tr>
"""


class ListTable(ui.table):
    """Store the source on the server. Quasar receives just the visible, sorted page."""

    def __init__(self, *, rows, columns, pagination=None, row_key=None, on_select=None, group_by=None,
                 cell_templates=None, **kwargs):
        self._source = []
        self._filters = {}
        self._order = []
        self._group = None
        self._group_field = group_by
        self._group_switch = None
        self._changed = []
        self._bar = None
        self._numbered = row_key is None
        initial = pagination if isinstance(pagination, dict) else {"rowsPerPage": pagination}
        size = initial.get("rowsPerPage")
        self._size = size if size in PAGE_SIZES else 25
        self._page = 1
        self.filtered_rows = []
        super().__init__(columns=[dict(c) for c in columns], rows=[], row_key=row_key or "_row", pagination=None, **kwargs)
        self.classes("rag-list-table w-full min-w-0 max-w-full").props(
            'hide-selected-banner flat bordered no-data-label="Нет записей"')
        self.on_select(self._selection_changed)
        if on_select:
            self.on_select(on_select)
        self.add_slot("header-cell", _HEADER)
        # A grouped body replaces Quasar's body-cell slots. Use the same row template in both modes.
        cells = "{{ col.value }}"
        for field, content in (cell_templates or {}).items():
            if not re.fullmatch(r"[a-zA-Z0-9_]+", field):
                raise ValueError("Invalid column key")
            self.add_slot("body-cell-" + field, f'<q-td :props="props">{content}</q-td>')
            cells = (f"""<template v-if="col.name === '{field}'">{content}</template>"""
                     f"<template v-else>{cells}</template>")
        self._grouped_body = _GROUPED_BODY.replace("<!-- cells -->", cells)
        self.on("filtercolumn", lambda e: self._filter_menu(e.args))
        self.on("ordercolumn", lambda e: self._sort(e.args))
        with self.add_slot("top"):
            with ui.row().classes("rag-list-tools rag-journal-toolbar w-full items-center gap-2").props("data-rag-local"):
                with ui.button("Фильтры", icon="tune").props(
                        f"flat dense no-caps id=rag-filters-{self.id}").classes("rag-list-open"):
                    self._filter_fields = ui.menu().props("auto-close").classes("rag-journal-panel")
                if group_by:
                    group_label = "По должностям" if any(
                        c["name"] == group_by and c.get("label") == "Должность" for c in self.columns
                    ) else "По группам"
                    self._group_switch = ui.switch(group_label, on_change=lambda e: self.group_by(
                        group_by if e.value else None)).props("dense").classes("text-sm")
                self._chips = ui.row().classes("rag-conditions items-center gap-1")
                with ui.row().classes("rag-sort-slot items-center gap-1"):
                    self._sort_chips = ui.row().classes("rag-sort-levels items-center gap-1")
                    self._sort_chips.on("pointerdown", self._move, js_handler="e => window.ragShiftSortDrag(e, emit)")
                    self._sort_chips.on("keydown", self._move, js_handler="""e => {
                        if (!e.altKey || !['ArrowLeft','ArrowRight'].includes(e.key)) return;
                        const chip=e.target.closest('[data-sort-field]');
                        if (!chip) return;
                        e.preventDefault();
                        const other=e.key==='ArrowLeft'?chip.previousElementSibling:chip.nextElementSibling;
                        if(other?.dataset.sortField) emit([chip.dataset.sortField,other.dataset.sortField]);
                    }""")
                    with ui.button("Сортировка", icon="sort").props(
                            'flat dense no-caps aria-label="Добавить сортировку"') as self._add_sort:
                        self._sort_fields = ui.menu().props("auto-close").classes("rag-journal-panel")
        with self.add_slot("bottom"):
            with ui.row().classes("rag-journal-pages w-full items-center justify-end gap-2").props("data-rag-local"):
                ui.select(list(PAGE_SIZES), value=self._size, label="Строк на странице",
                          on_change=self._resize).classes("w-40").props("outlined dense")
                ui.label(f"Максимум {PAGE_SIZES[-1]}").classes("rag-meta mr-auto")
                self._back = ui.button(icon="chevron_left", on_click=lambda: self._go(-1)).props(
                    'flat aria-label="Предыдущая страница"')
                self._range = ui.label().props("role=status")
                self._next = ui.button(icon="chevron_right", on_click=lambda: self._go(1)).props(
                    'flat aria-label="Следующая страница"')
        self._column_controls()
        if initial.get("sortBy") in self._fields:
            self._order.append((initial["sortBy"], bool(initial.get("descending"))))
        self._render_chips()
        self.rows = rows

    def _column_controls(self):
        self._filter_fields.clear()
        self._sort_fields.clear()
        self._fields = {}
        for i, col in enumerate(self.columns):
            key = col["name"]
            col["sortable"] = False
            if not col.setdefault("list_controls", bool(col.get("label")) and key not in ("actions", "details")):
                continue
            if "format" not in col:
                col.setdefault(":format", _DATE_FORMAT)
            col["anchor"] = f"rag-col-{self.id}-{i}"
            self._fields[key] = col
            with self._filter_fields:
                ui.menu_item(col["label"], on_click=lambda k=key: self._filter_menu(k, toolbar=True))
            with self._sort_fields:
                ui.menu_item(col["label"], on_click=lambda k=key: self._sort(k))
        self._filters = {k: v for k, v in self._filters.items() if k in self._fields}
        self._order = [(k, d) for k, d in self._order if k in self._fields]
        if self._group_switch is not None:
            self._group_switch.set_visibility(self._group_field in self._fields)
        if self._group and self._group not in self._fields:
            self.group_by(None)

    @ui.table.columns.setter
    def columns(self, value):
        self.props["columns"] = self._normalize_columns([dict(c) for c in value])
        self._column_controls()
        self._render_chips()
        self._rebuild()

    @property
    def rows(self):
        return self._source

    @rows.setter
    def rows(self, value):
        self.update_rows(value)

    def update_rows(self, rows, *, clear_selection=True, keep_page=False):
        self._source = [dict(row, _row=i) for i, row in enumerate(rows)] if self._numbered else list(rows)
        self._rebuild(keep=not clear_selection, keep_page=keep_page)

    @property
    def pagination(self):
        return {"rowsPerPage": self._size, "page": self._page}

    @pagination.setter
    def pagination(self, value):
        self._page = value.get("page", 1)
        self._show_page()

    def _handle_filter_change(self, filter_):
        if hasattr(self, "_fields"):
            self._rebuild(notify=True)

    def on_filter_change(self, callback):
        self._changed.append(callback)

    def _value(self, row, key):
        return row.get(self._fields[key].get("field", key))

    def group_by(self, key):
        if key == self._group or (key is not None and key not in self._fields):
            return
        self._group = key
        if self._group_switch is not None:
            self._group_switch.set_value(key == self._group_field)
        if key:
            self.add_slot("body", self._grouped_body)
        else:
            self.slots.pop("body", None)
            if self.columns:
                self.columns[0].pop("groupHeads", None)
        self._rebuild(keep=True, notify=True)

    def _matching(self, exclude=None):
        query = compact_text(self.filter or "")
        for row in self._source:
            if query and not any(query in compact_text(display(self._value(row, k))) for k in self._fields):
                continue
            if all(key == exclude or display(self._value(row, key)) == value for key, value in self._filters.items()):
                yield row

    def _rebuild(self, *, keep=False, notify=False, keep_page=False):
        if not keep_page:
            self._page = 1
        self.filtered_rows = list(self._matching())
        for key, reverse in reversed(self._order):
            self.filtered_rows.sort(key=lambda r: sort_key(self._value(r, key)), reverse=reverse)
        if self._group:
            self._group_counts = Counter(display(self._value(r, self._group)) for r in self.filtered_rows)
            labels = sorted(self._group_counts, key=sort_key, reverse=dict(self._order).get(self._group, False))
            rank = {label: i for i, label in enumerate(labels)}
            self.filtered_rows.sort(key=lambda r: rank[display(self._value(r, self._group))])
        self._show_page(keep=keep)
        if notify:
            for handler in self._changed:
                handle_event(handler, self._selection_event())

    def _show_page(self, *, keep=False):
        n = len(self.filtered_rows)
        self._page = max(1, min(self._page, (n + self._size - 1) // self._size))
        start = (self._page - 1) * self._size
        page = self.filtered_rows[start:start + self._size]
        if self._group:
            labels = [display(self._value(row, self._group)) for row in page]
            self.columns[0]["groupHeads"] = {
                str(i): dict(label=label or "Не указано", count=self._group_counts[label])
                for i, label in enumerate(labels) if not i or label != labels[i - 1]
            }
        self.props["rows"] = page
        if self.selected:
            checked = {r[self.row_key]: r.get("revision") for r in self.selected} if keep else {}
            retained = [r for r in page if r[self.row_key] in checked and r.get("revision") == checked[r[self.row_key]]]
            if not keep and len({r[self.row_key] for r in self.selected}) > self._size:
                ui.notify("Снято выделение со всех страниц.")
            if keep and len(checked) > len(retained):
                ui.notify(f"Снято отметок: {len(checked) - len(retained)}. Выбраны только строки текущей страницы.")
            self._select(retained)
        self._range.set_text(f"{start + 1 if n else 0}–{start + len(page)} из {n}")
        self._back.set_enabled(start > 0)
        self._next.set_enabled(start + len(page) < n)
        self.update()

    def _resize(self, event):
        if event.value in PAGE_SIZES:
            self._page = (self._page - 1) * self._size // event.value + 1
            self._size = event.value
            self._show_page()
            for handler in self._changed:
                handle_event(handler, self._selection_event())

    def _go(self, delta):
        self._page += delta
        self._show_page()

    @ui.table.selected.setter
    def selected(self, rows):
        self.props["selected"] = rows
        self._sync_bar()

    def _selection_event(self):
        return TableSelectionEventArguments(sender=self, client=self.client, selection=self.selected)

    def _select(self, rows):
        self.selected = rows
        for handler in self._selection_handlers:
            handle_event(handler, self._selection_event())

    def _selection_changed(self):
        keys = {row.get(self.row_key): row.get("revision") for row in self.selected}
        self.selected[:] = [row for row in self.props["rows"]
                            if row[self.row_key] in keys and row.get("revision") == keys[row[self.row_key]]]
        if len(keys) > len(self.selected):
            ui.notify("Выбраны только строки текущей страницы.")
        self._sync_bar()

    def _sync_bar(self):
        if self._bar is not None:
            self._bar.set_visibility(bool(self.selected))
            self._selection_text.set_text(f"Выбрано: {len(self.selected)}")

    @contextmanager
    def selection_bar(self):
        with ui.row().classes("rag-list-selection items-center gap-2") as self._bar:
            self._selection_text = ui.label().classes("font-medium mr-auto").props("role=status")
            yield
            ui.button(icon="close", on_click=lambda: self._select([])).props(
                'flat dense round aria-label="Снять выделение" data-rag-local').tooltip("Снять выделение")
        self._sync_bar()

    def on_edit(self, callback):
        def edit(event):
            for row in self.props["rows"]:
                if [row[self.row_key], row.get("revision")] == event.args:
                    self._select([row])
                    handle_event(callback, self._selection_event())
                    return

        self.on("rowDblclick", edit, js_handler="""(event,row) => {
            if (!event.target.closest('button,a,input,.q-checkbox,[role=button]'))
                emit([row[KEY],row.revision ?? null]);
        }""".replace("KEY", repr(self.row_key)))

    def _filter_menu(self, key, *, toolbar=False):
        if not isinstance(key, str) or key not in self._fields:
            return
        col = self._fields[key]
        target = f"rag-filters-{self.id}" if toolbar else col["anchor"]
        numbers = Counter(display(self._value(row, key)) for row in self._matching(exclude=key))
        if key in self._filters:
            numbers.setdefault(self._filters[key], 0)
        options = {v: v or "Не указано" for v in sorted(numbers, key=sort_key)}

        def choose(value=None):
            menu.close()
            if key not in self._fields:
                return
            self._filter(key, value)

        with ui.menu(value=True).props(
                f'no-parent-event target="#{target}" anchor="bottom left" self="top left" :transition-duration=0'
        ).classes("rag-column-filter") as menu:
            with ui.column().classes("w-full gap-2 p-3"):
                with ui.row().classes("w-full items-center gap-1"):
                    ui.icon("filter_alt", color="primary", size="18px")
                    ui.label(col["label"]).classes("font-semibold mr-auto")
                    ui.button(icon="close", on_click=menu.close).props('flat round dense aria-label="Закрыть фильтр"')
                _choice_list(key, col["label"], options, self._filters.get(key), choose, numbers=numbers)
                if key in self._filters:
                    ui.button("Сбросить", icon="filter_alt_off", on_click=choose).props("flat dense no-caps")
        menu.on("hide", menu.delete)

    def _filter(self, key, value=None):
        if key is None:
            self._filters.clear()
        elif value is None:
            self._filters.pop(key, None)
        else:
            self._filters[key] = value
        self._render_chips()
        self._rebuild(notify=True)

    def reset_filters(self):
        self._filter(None)

    def _move(self, event):
        pair = event.args
        keys = [k for k, _ in self._order]
        if isinstance(pair, list) and len(pair) == 2 and all(k in keys for k in pair):
            self._order.insert(keys.index(pair[1]), self._order.pop(keys.index(pair[0])))
            self._render_chips()
            self._rebuild(keep=True, notify=True)

    def _sort(self, key, *, remove=False):
        if key is None:
            self._order.clear()
        elif isinstance(key, str) and key in self._fields:
            order = dict(self._order)
            if remove:
                order.pop(key, None)
            else:
                order[key] = not order.get(key, True)
            self._order = list(order.items())
        else:
            return
        self._render_chips()
        self._rebuild(keep=True, notify=True)

    def _render_chips(self):
        self._chips.clear()
        self._sort_chips.clear()
        self._add_sort.set_text("" if self._order else "Сортировка")
        for key, col in self._fields.items():
            col.update(filtered=key in self._filters, level=0)
        with self._chips:
            for key, value in self._filters.items():
                label = self._fields[key]["label"]
                ui.button(f"{label} · {value or 'Не указано'}", icon="close",
                          on_click=lambda k=key: self._filter(k)).props("flat dense no-caps").tooltip("Снять фильтр")
            if self._filters:
                ui.button(icon="filter_alt_off", on_click=self.reset_filters).props(
                    'flat dense aria-label="Сбросить фильтры"').tooltip("Сбросить фильтры")
        with self._sort_chips:
            for i, (key, reverse) in enumerate(self._order, 1):
                col = self._fields[key]
                col.update(level=i, reverse=reverse)
                label = col["label"]
                with ui.row().classes("rag-sort-chip items-center gap-0") as chip:
                    if len(self._order) > 1:
                        chip.props["data-sort-field"] = key
                        ui.icon("drag_indicator", size="15px").tooltip("Изменить приоритет сортировки")
                    ui.button(f"{i}. {label}", icon="arrow_downward" if reverse else "arrow_upward",
                              on_click=lambda k=key: self._sort(k)).props("flat dense no-caps").tooltip("Изменить направление")
                    ui.button(icon="close", on_click=lambda k=key: self._sort(k, remove=True)).classes(
                        "rag-sort-remove").props(f'flat dense round size=sm aria-label="Убрать сортировку: {label}"')
            if self._order:
                ui.button(icon="restart_alt", on_click=lambda: self._sort(None)).classes("rag-sort-reset").props(
                    'flat dense round aria-label="Сбросить сортировку"').tooltip("Сбросить сортировку")
