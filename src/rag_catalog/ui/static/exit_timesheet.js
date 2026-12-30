// A cell represents one employee, date and shift, not a count of journal records.
const dateLabel = iso => iso.split('-').reverse().join('.');
const normalize = text => text.toLocaleLowerCase('ru').replaceAll('ё', 'е');
const states = {empty: '', draft: 'Черновик', submitted: 'На проверке',
                approved: 'Подтверждено', mixed: 'Разные статусы'};

export default {
  props: {sheet: Object, loading: Boolean},
  emits: ['save', 'dirty'],
  data() {
    return {rows: [], search: '', position: '', active: null, issue: '', saving: false, confirmation: null};
  },
  computed: {
    token() { return this.sheet?.token; },
    busy() { return this.loading || this.saving; },
    days() {
      const now = new Date();
      const today = Date.UTC(now.getFullYear(), now.getMonth(), now.getDate());
      return (this.sheet?.days || []).map(iso => {
        const utc = new Date(iso + 'T00:00:00Z');
        const dow = utc.getUTCDay();
        return {iso, weekend: dow === 0 || dow === 6, today: +utc === today,
                weekday: ['Вс', 'Пн', 'Вт', 'Ср', 'Чт', 'Пт', 'Сб'][dow], label: iso.slice(-2)};
      });
    },
    positions() {
      return [...new Set(this.rows.flatMap(row => row.positions))].sort((a,b) => a.localeCompare(b, 'ru'));
    },
    visible() {
      const words = normalize(this.search).trim().split(/\s+/);
      return this.rows.filter(row => (!this.position || row.positions.includes(this.position)) &&
        words.every(word => row.lookup.includes(word)));
    },
    totals() {
      const totals = {days: this.days.map(() => 0), employees: [], all: 0, approved: 0, unpriced: 0,
                      changed: [], removed: [], approvable: [], hidden: 0};
      const visible = new Set(this.visible);
      for (const row of this.rows) {
        if (!visible.has(row)) {
          totals.hidden += row.cells.filter(this.changed).length;
          continue;
        }
        let count = 0;
        for (const cell of row.cells) {
          if (cell.marked) {
            count++;
            totals.days[cell.j]++;
            if (cell.status === 'approved') totals.approved++;
            if (cell.unpriced) totals.unpriced++;
            if (!cell.locked) totals.approvable.push(cell);
          }
          if (this.changed(cell)) {
            totals.changed.push(cell);
            if (!cell.marked) totals.removed.push(cell);
          }
        }
        totals.employees[row.index] = count;
        totals.all += count;
      }
      return totals;
    },
    dirty() { return this.totals.changed.length + this.totals.hidden; },
    blocked() { return this.busy || !!this.totals.hidden; },
    feedback() {
      if (this.issue) return this.issue;
      if (this.totals.hidden) return 'Изменений вне отбора — ' + this.totals.hidden + '. Сбросьте фильтры для сохранения.';
      if (this.active) return this.title(this.active);
      return 'Отметьте дни щелчком или пробелом. В расчёт входят только подтверждённые выходы. Занятые смены меняются в диспетчерской.';
    },
  },
  watch: {
    token: {
      immediate: true,
      handler() {
        this.active = this.confirmation = null;
        this.saving = false;
        this.issue = '';
        this.rows = (this.sheet?.rows || []).map((row, i) => ({
          ...row, index: i, version: 0, lookup: normalize(row.name),
          positions: row.positions || [row.position || 'Без должности'],
          missingRate: Object.values(row.cells).some(c => c.unpriced && (!c.locked || c.marked)),
          cells: this.days.map(({iso}, j) => {
            const c = row.cells[iso] || {locked: true, reason: 'Нет данных на эту дату', status: 'empty'};
            return {...c, i, j, day: iso, marked: !!c.marked, original: !!c.marked,
                    locked: c.locked || !['empty','draft'].includes(c.status)};
          }),
        }));
        if (!this.positions.includes(this.position)) this.position = '';
      },
    },
    dirty(count) { this.$emit('dirty', {count}); },
  },
  methods: {
    dateLabel,
    changed(cell) { return cell.marked !== cell.original; },
    describe(cell) { return this.rows[cell.i].name + ' · ' + dateLabel(cell.day); },
    title(cell) {
      const status = this.changed(cell) ? (cell.marked ? 'Новый выход' : 'Черновик к удалению') : states[cell.status];
      return [this.describe(cell), 'Смена ' + this.sheet.shift, this.sheet.employers?.[cell.employer_id],
              status, cell.reason, cell.unpriced && 'Нет ставки за выход',
              cell.other_shifts?.length && ('Другие смены в этот день — ' + cell.other_shifts.join(', '))]
        .filter(Boolean).join(' · ');
    },
    resetFilter() { this.search = this.position = ''; this.active = null; },
    toggle(cell) {
      this.active = cell;
      if (this.busy || cell.locked) return;
      this.issue = '';
      cell.marked = !cell.marked;
      this.rows[cell.i].version++;
    },
    navigate(event, cell, i) {
      const offset = {ArrowDown:[1,0], ArrowUp:[-1,0], ArrowRight:[0,1], ArrowLeft:[0,-1]}[event.key];
      if (!offset || this.busy) return;
      event.preventDefault();
      const dest = this.visible[i + offset[0]]?.cells[cell.j + offset[1]];
      if (!dest) return;
      const button = this.$refs.body.querySelector('[data-cell="' + dest.i + '-' + dest.j + '"]');
      button.focus({preventScroll: true});
      button.scrollIntoView({block: 'nearest', inline: 'nearest'});
    },
    fail(message, stale = false) {
      this.saving = stale;
      this.issue = message;
    },
    prepare(approve) {
      if (this.blocked) return;
      const items = approve ? [...this.totals.approvable, ...this.totals.removed] : this.totals.changed;
      if (!items.length) return;
      const changes = items.map(c => ({
        employee: this.rows[c.i].employee, day: c.day, marked: c.marked,
        id: c.id ?? null, revision: c.revision ?? null, employer_id: c.employer_id ?? null,
      }));
      const payload = {token: this.token, changes, approve};
      if (approve || this.totals.removed.length) this.confirmation = payload;
      else this.submit(payload);
    },
    submit(payload) {
      if (!payload || payload.token !== this.token || this.blocked) return;
      this.saving = true;
      this.confirmation = null;
      this.$emit('save', payload);
    },
  },
  template: `
  <div class="rag-salary-sheet rag-exit-sheet" :aria-busy="busy">
    <div v-if="!rows.length" class="st-empty" role="status">
      <q-spinner v-if="loading" size="24px" />
      <strong v-else-if="issue">{{issue}}</strong>
      <template v-else>
        <strong>Нет сотрудников с оплатой за смену в этом месяце</strong>
        <span>В «Настройках зарплаты» проверьте должность, способ оплаты и дату начала.</span>
      </template>
    </div>
    <template v-else>
      <div class="st-tools">
        <input aria-label="Поиск по ФИО" type="search" placeholder="Поиск по ФИО" v-model="search"
               @input="active = null" :disabled="busy" />
        <select aria-label="Должность" v-model="position" @change="active = null" :disabled="busy">
          <option value="">Все должности</option>
          <option v-for="name in positions" :key="name" :value="name">{{name}}</option>
        </select>
        <q-btn v-if="search || position" flat dense round icon="filter_alt_off" aria-label="Сбросить фильтры"
               :disable="busy" @click="resetFilter" />
        <span class="st-count">Сотрудников {{visible.length}} из {{rows.length}}</span>
      </div>
      <div class="st-feedback" :class="{'st-alert':issue || totals.hidden || active?.unpriced}"
           role="status">{{feedback}}</div>
      <div class="st-scroll">
        <table aria-label="Выходы по дням">
          <thead><tr>
            <th class="st-person" scope="col">Сотрудник <small>Должность · организация</small></th>
            <th v-for="day in days" :key="day.iso" scope="col" :class="{'st-weekend':day.weekend, 'st-today':day.today}"
                :aria-current="day.today ? 'date' : null" :title="dateLabel(day.iso)">
              <small>{{day.weekday}}</small>{{day.label}}
            </th>
            <th class="st-total" scope="col">Итого<small>выходов</small></th>
          </tr></thead>
          <tbody ref="body">
            <tr v-for="(row, i) in visible" :key="row.employee" :data-employee="row.employee"
                v-memo="[row,row.version,busy,i]">
              <th class="st-person" scope="row">
                {{row.name}}
                <small>{{row.position || 'Без должности'}}{{row.employer ? ' · ' + row.employer : ''}}</small>
                <small v-if="row.missingRate" class="st-missing">Проверьте ставку за выход</small>
                <small v-if="row.note" class="st-missing">{{row.note}}</small>
              </th>
              <td v-for="c in row.cells" :key="c.day" :data-day="c.day"
                  :class="['st-' + c.status, {'st-weekend':days[c.j].weekend, 'st-locked':c.locked,
                          'st-edited':changed(c), 'ex-unpriced':c.unpriced}]">
                <button type="button" class="ex-mark" role="checkbox" :aria-checked="c.marked"
                        :aria-disabled="busy || c.locked" :disabled="busy" :tabindex="c.locked ? -1 : 0"
                        :data-cell="row.index+'-'+c.j" :aria-label="describe(c)" :title="title(c)"
                        @click="toggle(c)" @focus="active=c" @keydown="navigate($event,c,i)">
                  <q-icon v-if="c.marked" name="check_box" size="20px" />
                  <q-icon v-else-if="c.locked" name="lock_outline" size="15px" />
                  <q-icon v-else name="check_box_outline_blank" size="18px" />
                  <small v-if="c.unpriced && c.marked" class="st-alert">!</small>
                  <small v-if="c.other_shifts?.length" class="ex-other">+{{c.other_shifts.join(',')}}</small>
                </button>
              </td>
              <td class="st-total">{{totals.employees[row.index]}}</td>
            </tr>
            <tr v-if="!visible.length"><th class="st-person" scope="row">Нет совпадений</th></tr>
          </tbody>
          <tfoot><tr>
            <th class="st-person" scope="row">Итого · смена {{sheet.shift}}</th>
            <td v-for="(count, j) in totals.days" :key="j">{{count}}</td>
            <td class="st-total">{{totals.all}}</td>
          </tr></tfoot>
        </table>
      </div>
      <div class="st-footer">
        <div class="st-legend">
          <span class="st-ok">✓ Подтверждено {{totals.approved}}</span>
          <span class="st-pending">● Черновик</span>
          <span class="st-alert">! Без ставки {{totals.unpriced}}</span>
          <span>+ № другой смены</span>
          <span class="st-changes">Изменено {{dirty}}</span>
        </div>
        <q-btn outline no-caps color="primary" icon="save" label="Сохранить черновик"
               :disable="blocked || !totals.changed.length" @click="prepare(false)" />
        <q-btn no-caps unelevated color="primary" icon="done_all" label="Сохранить и подтвердить"
               :disable="blocked || !totals.approvable.length" @click="prepare(true)" />
      </div>
      <q-dialog :model-value="!!confirmation" @update:model-value="v => {if (!v) confirmation=null}">
        <q-card v-if="confirmation" class="rag-card q-pa-md" style="width: 490px; max-width: 94vw">
          <div class="text-lg font-semibold">{{confirmation.approve ? 'Подтвердить выходы?' : 'Удалить черновики?'}}</div>
          <template v-if="confirmation.approve">
            <p class="q-mt-sm">
              Смена {{sheet.shift}}. Будут подтверждены новые выходы и доступные черновики по видимым сотрудникам.
              Всего {{totals.approvable.length}}, из них ранее сохранённых черновиков {{totals.approvable.filter(c => c.id).length}}.
            </p>
            <p v-if="totals.approvable.some(c => c.unpriced)" class="q-my-sm text-weight-medium"
               style="color: color-mix(in srgb, var(--rag-warn) 75%, var(--rag-text))">
              Сумма за выходы без ставки появится после назначения ставки.
            </p>
            <ul style="max-height: 34vh; overflow-y: auto">
              <li v-for="c in totals.approvable" :key="c.i+'-'+c.j">
                {{describe(c)}} · {{sheet.employers[c.employer_id]}}{{c.unpriced ? ' · Без ставки' : ''}}
              </li>
            </ul>
          </template>
          <div v-if="totals.removed.length" class="q-mt-sm">
            Будут удалены черновики ({{totals.removed.length}}).
            <ul style="max-height: 24vh; overflow-y: auto"><li v-for="c in totals.removed" :key="c.i+'-'+c.j">{{describe(c)}}</li></ul>
          </div>
          <div class="row justify-end q-mt-md">
            <q-btn no-caps flat label="Отмена" @click="confirmation=null" />
            <q-btn no-caps unelevated color="primary" :label="confirmation.approve ? 'Подтвердить' : 'Сохранить'"
                   :disable="blocked" @click="submit(confirmation)" />
          </div>
        </q-card>
      </q-dialog>
    </template>
  </div>`,
};
