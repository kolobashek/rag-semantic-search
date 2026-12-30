"""Use the same Quasar table, selection and row actions for compact phone views."""

from nicegui import ui

_MOBILE_CSS = """
@media (min-width: 761px) {
    .rag-shift-view .rag-shift-layout { display: none !important; }
}
.rag-shift-journal .rag-shift-card {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr);
    width: 100%;
    padding: 2px 12px 0 2px;
    color: var(--rag-text);
    background: var(--rag-surface-strong);
    border-bottom: 1px solid var(--rag-border);
    font-size: 13px;
    line-height: 1.4;
    overflow-wrap: anywhere;
    font-variant-numeric: tabular-nums;
}
.rag-shift-journal .rag-shift-card:last-child { border-bottom: none; }
.rag-shift-journal .rag-shift-card.is-selected {
    background: color-mix(in srgb, var(--rag-action) 12%, var(--rag-surface-strong));
}
.rag-shift-card .q-checkbox { align-self: start; }
.rag-shift-card .shift-info { display: flex; flex-direction: column; gap: 2px; }
.rag-shift-card .shift-person {
    display: flex; align-items: center; justify-content: space-between; gap: 4px;
    font-size: 14px; font-weight: 600;
}
.rag-shift-card .shift-more { margin-right: -6px; }
.rag-shift-card .shift-detail { color: var(--rag-muted); font-size: 12px; }
.rag-shift-card .shift-line { display: flex; align-items: baseline; flex-wrap: wrap; gap: 3px 8px; }
.rag-shift-card .shift-place { font-weight: 500; }
.rag-shift-card .shift-badges { align-items: center; margin-top: 2px; }
.rag-shift-card .shift-qty { font-weight: 500; margin-left: auto; }
.rag-shift-card .shift-actions { justify-content: space-between; align-items: center; }
.rag-shift-card .shift-actions .rag-shift-link { max-width: 100%; min-height: 38px; white-space: normal; }
.rag-shift-card .q-badge { white-space: normal; }
"""

_MOBILE_ITEM = """
<article :key="props.row.id" class="rag-shift-card" :class="{'is-selected': props.selected}"
         :aria-label="'Смена №' + props.row.id">
  <q-checkbox v-model="props.selected" :aria-label="'Выбрать смену №' + props.row.id" />
  <div class="shift-info">
    <div v-if="props.row.driver_group_count" class="rag-driver-head">
      {{ props.row.driver_group_name || 'Без должности' }} · {{ props.row.driver_group_count }}
    </div>
    <div class="shift-person">
      <span>{{ props.row.employee_name || 'Исполнитель не указан' }}</span>
      <q-btn flat round dense class="shift-more" icon="more_horiz" color="primary" data-rag-local
             :aria-label="'Действия со сменой №' + props.row.id">
        <q-menu auto-close class="rag-journal-menu">
          <q-btn flat no-caps icon="open_in_new" label="Открыть смену"
                 @click="$parent.$emit('openshift', props.row.id)" />
          <q-btn v-if="props.row.entry_type === 'vehicle'" flat no-caps icon="description"
                 :label="props.row.waybill_number ? 'Открыть путевой лист' : 'Оформить путевой лист'"
                 @click="$parent.$emit('openwaybill', props.row.id)" />
          <q-btn v-if="props.row.rental_mismatch" flat no-caps icon="handshake" label="Проверить аренду"
                 @click="$parent.$emit('checkrental', props.row.id)" />
          <q-btn flat no-caps :icon="props.selected ? 'check_box_outline_blank' : 'check_box'"
                 :label="props.selected ? 'Снять выделение' : 'Выбрать смену'"
                 @click="props.selected = !props.selected" />
        </q-menu>
      </q-btn>
    </div>
    <div v-if="props.row.driver_group_name && !props.row.driver_group_count" class="shift-detail">
      {{ props.row.driver_group_name }}
    </div>
    <div class="shift-line">
      <span class="shift-place">
        {{ props.row.entry_type === 'attendance' ? 'Явка без техники' : (props.row.equipment || 'Техника не указана') }}
        <template v-if="props.row.workplace"> · {{ props.row.workplace }}</template>
      </span>
      <span v-if="props.row.hours" class="shift-qty">{{ props.row.hours }} ч</span>
    </div>
    <div class="shift-line shift-detail">
      <span>{{ props.row.organization }} · Смена {{ props.row.shift_number }}</span>
      <span v-if="props.row.repair">Ремонт {{ props.row.repair }} ч</span>
      <span v-if="props.row.extra_time">{{ props.row.extra_time }}</span>
      <span v-if="props.row.trips">Рейсов {{ props.row.trips }}</span>
    </div>
    <div class="shift-line shift-badges">
      <q-badge :class="'rag-shift-' + props.row.status"
               :label="props.row.status_label" />
      <q-badge v-if="props.row.review_required" color="amber" text-color="black" label="Проверить" />
      <q-badge v-else-if="props.row.hr_review" class="rag-shift-submitted" label="Кадры" />
      <q-badge v-if="props.row.conflict" color="negative" :label="'Пересечение · ' + props.row.conflict" />
      <button v-if="props.row.rental_mismatch" class="rag-check-rental" type="button" data-rag-local
              @click.stop="$parent.$emit('checkrental', props.row.id)">Проверить аренду</button>
      <q-badge v-else-if="props.row.crew_rental_id" class="rag-shift-rental" label="Аренда" />
    </div>
    <div class="shift-line shift-actions">
      <button class="rag-shift-link" type="button" data-rag-local
              :aria-label="'Открыть смену №' + props.row.id"
              @click.stop="$parent.$emit('openshift', props.row.id)">
        {{ props.row.work_date.split('-').reverse().join('.') }}
      </button>
      <button v-if="props.row.entry_type === 'vehicle'" class="rag-shift-link" type="button" data-rag-local
              :aria-label="'Открыть путевой лист ' + (props.row.waybill_number || ('смены №' + props.row.id))"
              @click.stop="$parent.$emit('openwaybill', props.row.id)">
        {{ props.row.waybill_number || 'Оформить' }}
      </button>
    </div>
  </div>
</article>
"""


def install_mobile_journal(table: ui.table) -> None:
    """Place the layout switch in the current toolbar, retaining an explicit table choice."""
    ui.add_css(_MOBILE_CSS)
    table.add_slot("item", _MOBILE_ITEM)

    compact = True

    def update_layout() -> None:
        table.props[":grid"] = "Quasar.Screen.width <= 760" if compact else "false"
        label = "Полная таблица" if compact else "Компактный список"
        switch.props.update({"aria-label": label, "title": label, "icon": "table_view" if compact else "view_list"})

    def toggle_layout() -> None:
        nonlocal compact
        compact = not compact
        update_layout()

    switch = ui.button(on_click=toggle_layout).classes("rag-shift-layout").props("flat dense data-rag-local")
    update_layout()
