// Only send the actual minutes. A blank is distinct from an approval of an existing draft.
function parseHours(raw) {
  const text = raw.trim().replace(',', '.');
  if (!text) return 0;
  const clock = /^(\d{1,2}):([0-5]\d)$/.exec(text);
  if (clock) {
    const minutes = Number(clock[1]) * 60 + Number(clock[2]);
    return minutes <= 1440 ? minutes : NaN;
  }
  if (!/^(?:\d{1,2}(?:\.\d{0,10})?|\.\d{1,10})$/.test(text)) return NaN;
  const [whole, fraction = ''] = text.split('.');
  const scale = 10 ** fraction.length;
  const ticks = Number(whole) * scale + Number(fraction);
  const minutes = Math.round(ticks * 60 / scale);
  // Never interpret a small positive value as an instruction to remove an existing draft.
  return ticks > 24 * scale || (ticks && !minutes) ? NaN : minutes;
}

function hours(minutes) {
  if (!Number.isFinite(minutes)) return '—';
  return Math.floor(minutes / 60) + (minutes % 60 ? ':' + String(minutes % 60).padStart(2, '0') : '');
}

const shortDate = day => day ? day.split('-').reverse().join('.') : '';
const normalize = value => value.toLocaleLowerCase('ru').replaceAll('ё', 'е');
const statusNames = {empty: '', draft: 'Черновик', submitted: 'На проверке',
                     approved: 'Подтверждено', mixed: 'Смены с разными статусами'};

export default {
  props: {sheet: Object, loading: Boolean},
  emits: ['save', 'dirty', 'employment'],
  data() {
    return {rows: [], search: '', employer: '', active: null, issue: '', saving: false, confirmation: null};
  },
  computed: {
    token() { return this.sheet?.token; },
    days() {
      const now = new Date();
      const today = Date.UTC(now.getFullYear(), now.getMonth(), now.getDate());
      const dates = this.sheet?.days || [];
      return dates.map(iso => {
        const utc = new Date(iso + 'T00:00:00Z');
        const day = utc.getUTCDay();
        return {iso, weekend: day === 0 || day === 6, today: +utc === today,
                weekday: ['Вс', 'Пн', 'Вт', 'Ср', 'Чт', 'Пт', 'Сб'][day],
                label: dates.length <= 7 ? shortDate(iso).slice(0, 5) : iso.slice(-2)};
      });
    },
    employers() {
      return [...new Set(this.rows.flatMap(row => row.employer_names))].sort((a,b) => a.localeCompare(b, 'ru'));
    },
    visible() {
      const words = normalize(this.search).trim().split(/\s+/);
      return this.rows.filter(row => (!this.employer || row.employer_names.includes(this.employer))
        && words.every(word => row.lookup.includes(word)));
    },
    totals() {
      const result = {days: this.days.map(() => 0), employees: [], all: 0, approved: 0, drafts: [],
                      changed: [], removed: [], invalid: [], hidden: 0};
      const visible = new Set(this.visible);
      for (const row of this.rows) {
        if (!visible.has(row)) {
          result.hidden += row.cells.filter(cell => this.changed(cell)).length;
          continue;
        }
        let total = 0;
        row.cells.forEach((cell,j) => {
          const minutes = cell.minutes;
          total += minutes;
          result.days[j] += minutes;
          result.approved += cell.approved_minutes || 0;
          if (cell.locked) return;
          if (!Number.isFinite(minutes)) result.invalid.push(cell);
          if (this.changed(cell)) {
            result.changed.push(cell);
            if (minutes === 0 && cell.id) result.removed.push(cell);
          }
          if (minutes > 0 && (cell.status === 'draft' || this.changed(cell))) result.drafts.push(cell);
        });
        result.employees[row.index] = total;
        result.all += total;
      }
      return result;
    },
    dirty() { return this.totals.changed.length + this.totals.hidden; },
    approvals() {
      const byEmployer = new Map();
      for (const cell of this.totals.drafts) {
        const name = this.sheet.employers[cell.employer_id];
        if (!byEmployer.has(name)) byEmployer.set(name, {name, minutes:0, people:new Map()});
        const group = byEmployer.get(name);
        group.minutes += cell.minutes;
        group.people.set(cell.i, (group.people.get(cell.i) || 0) + cell.minutes);
      }
      return [...byEmployer.values()];
    },
    busy() { return this.loading || this.saving; },
    blocked() { return !!(this.busy || this.totals.invalid.length || this.totals.hidden); },
    feedback() {
      if (this.issue) return this.issue;
      if (this.totals.hidden) return 'Изменений вне отбора: ' + this.totals.hidden + '. Сбросьте фильтры для сохранения.';
      const cell = this.totals.invalid[0];
      if (cell) return this.describe(cell) + '. Укажите до 24 часов, например 8, 7:30 или 7,5.';
      if (this.totals.removed.length) return 'Черновиков к удалению: ' + this.totals.removed.length;
      if (this.active) return this.title(this.active);
      return 'Введите часы по факту выхода, например 8, 7:30 или 7,5. В расчёт входят только подтверждённые часы.'
        + (this.sheet.can_edit_employment ? ' Карандаш у ФИО открывает трудоустройство.' : '');
    },
  },
  watch: {
    token: {
      immediate: true,
      handler() {
        this.saving = false;
        this.confirmation = this.active = null;
        this.issue = '';
        this.rows = (this.sheet?.rows || []).map((row, i) => ({
          ...row, index: i, version: 0, lookup: normalize(row.name),
          employer_names: row.employer_names || (row.employer ? [row.employer] : []),
          cells: this.days.map(({iso}, j) => {
            const cell = row.cells[iso] || {locked: true, reason: 'Нет данных на эту дату', status: 'empty'};
            const minutes = cell.minutes || 0;
            const locked = cell.locked || !['empty','draft'].includes(cell.status);
            return {...cell, locked, i, j, day: iso, minutes, original: minutes, text: minutes ? hours(minutes) : ''};
          }),
        }));
        if (!this.employers.includes(this.employer)) this.employer = '';
      },
    },
    dirty(count) { this.$emit('dirty', {count}); },
  },
  methods: {
    hours, shortDate,
    changed(cell) { return cell.minutes !== cell.original; },
    describe(cell) { return this.rows[cell.i].name + ' · ' + shortDate(cell.day); },
    title(cell) {
      const employer = !cell.locked && this.sheet.employers?.[cell.employer_id];
      const status = this.changed(cell) ? 'Изменено' : statusNames[cell.status];
      return [this.describe(cell), employer, status, cell.reason].filter(Boolean).join(' · ');
    },
    resetFilter() { this.search = ''; this.employer = ''; this.active = null; },
    write(cell, text) {
      if (this.busy || cell.locked) return;
      this.issue = '';
      cell.text = text;
      cell.minutes = parseHours(text);
      this.rows[cell.i].version++;
    },
    format(cell) {
      if (!Number.isFinite(cell.minutes) || this.rows[cell.i]?.cells[cell.j] !== cell) return;
      const text = cell.minutes ? hours(cell.minutes) : '';
      if (cell.text === text) return;
      cell.text = text;
      this.rows[cell.i].version++;
    },
    focus(cell) {
      const input = this.$refs.body.querySelector('[data-cell="' + cell.i + '-' + cell.j + '"]');
      if (!input) return;
      input.focus({preventScroll: true});
      input.select();
      input.scrollIntoView({block: 'nearest', inline: 'nearest'});
    },
    quick(value) {
      if (!this.active || this.active.locked) return;
      this.write(this.active, value);
      this.$nextTick(() => { if (this.active) this.focus(this.active); });
    },
    navigate(event, cell, rowIndex) {
      if (event.isComposing || this.busy) return;
      const key = event.key;
      if (key === 'Escape' && this.changed(cell)) {
        event.preventDefault();
        event.stopPropagation();
        this.write(cell, cell.original ? hours(cell.original) : '');
        return;
      }
      if (key === 'Tab') {
        const stride = event.shiftKey ? -1 : 1;
        const count = this.days.length;
        for (let k = rowIndex * count + cell.j + stride; k >= 0 && k < this.visible.length * count; k += stride) {
          const destination = this.visible[Math.floor(k / count)].cells[k % count];
          if (destination.locked) continue;
          event.preventDefault();
          this.focus(destination);
          return;
        }
      } else if (['Enter', 'ArrowDown', 'ArrowUp'].includes(key)) {
        event.preventDefault();
        const stride = key === 'ArrowUp' || (key === 'Enter' && event.shiftKey) ? -1 : 1;
        for (let i = rowIndex + stride; i >= 0 && i < this.visible.length; i += stride) {
          const destination = this.visible[i].cells[cell.j];
          if (!destination.locked) return this.focus(destination);
        }
        event.target.blur();
      }
    },
    paste(event, cell, rowIndex) {
      const text = event.clipboardData?.getData('text/plain') || '';
      if (!/[\t\r\n]/.test(text)) return;
      event.preventDefault();
      if (this.busy || cell.locked) return;
      if (text.length > 200000) {
        this.issue = 'Уменьшите диапазон вставки.';
        return;
      }
      const block = text.replace(/\r\n?/g, '\n').replace(/\n$/, '').split('\n').map(line => line.split('\t'));
      if (rowIndex + block.length > this.visible.length || block.some(line => cell.j + line.length > this.days.length)) {
        this.issue = 'Вставка выходит за границы таблицы. Проверьте строки и даты.';
        return;
      }
      const changes = [];
      for (const [i, line] of block.entries()) {
        for (const [j, value] of line.entries()) {
          // Blank spreadsheet cells must not remove recorded attendance.
          if (!value.trim()) continue;
          const target = this.visible[rowIndex + i].cells[cell.j + j];
          if (target.locked || !Number.isFinite(parseHours(value))) {
            this.issue = 'Вставка отменена. ' + this.describe(target) +
              (target.locked ? ' · ' + (target.reason || 'Ячейка защищена') : ' · Проверьте часы');
            return;
          }
          changes.push([target, value.trim()]);
        }
      }
      for (const [target, value] of changes) {
        this.write(target, value);
        this.format(target);
      }
    },
    fail(message) {
      this.saving = false;
      this.issue = message || 'Данные не сохранены. Проверьте таблицу.';
    },
    prepare(approve) {
      if (this.blocked) return;
      const items = approve ? [...this.totals.drafts, ...this.totals.removed] : this.totals.changed;
      if (!items.length) return;
      const changes = items.map(c => ({
        employee: this.rows[c.i].employee, day: c.day, minutes: c.minutes,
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
  <div class="rag-salary-sheet" :aria-busy="busy">
    <div v-if="!rows.length" class="st-empty" role="status">
      <q-spinner v-if="loading" size="24px" />
      <strong v-else-if="issue">{{issue}}</strong>
      <template v-else>
        <strong>Нет сотрудников на окладе за этот период</strong>
        <span>Выберите другой период или укажите сотруднику способ оплаты «Оклад».</span>
      </template>
    </div>
    <template v-else>
      <div class="st-tools">
        <input aria-label="Поиск по ФИО" type="search" placeholder="Поиск по ФИО" v-model="search"
               @input="active = null" :disabled="busy" />
        <select v-if="employers.length" aria-label="Работодатель" v-model="employer" @change="active = null" :disabled="busy">
          <option value="">Все работодатели</option>
          <option v-for="name in employers" :key="name" :value="name">{{name}}</option>
        </select>
        <q-btn v-if="search || employer" flat dense round icon="filter_alt_off" aria-label="Сбросить фильтры"
               :disable="busy" @click="resetFilter" />
        <div class="st-presets" aria-label="Быстрый ввод часов">
          <button v-for="value in ['4','6','8','11','12','']" :key="value" type="button" tabindex="-1"
                  :aria-label="value ? 'Поставить ' + value + ' ч' : 'Очистить ячейку'"
                  :disabled="busy || !active || active.locked" @mousedown.prevent @click="quick(value)">
            <template v-if="value">{{value}} ч</template><q-icon v-else name="backspace" size="16px" />
          </button>
        </div>
        <span class="st-count">Сотрудников {{visible.length}} из {{rows.length}}</span>
      </div>
      <div class="st-feedback" :class="{'st-alert':issue || totals.hidden || totals.invalid.length || totals.removed.length}"
           role="status">{{feedback}}</div>
      <div class="st-scroll">
        <table aria-label="Табель по дням">
          <thead><tr>
            <th class="st-person" scope="col">Сотрудник <small>Работодатель · дата приёма</small></th>
            <th v-for="d in days" :key="d.iso" scope="col" :class="{'st-weekend':d.weekend, 'st-today':d.today}"
                :aria-current="d.today ? 'date' : null" :title="shortDate(d.iso)">
              <small>{{d.weekday}}</small>{{d.label}}
            </th>
            <th class="st-total" scope="col">Итого<small>часов</small></th>
          </tr></thead>
          <tbody ref="body">
            <tr v-for="(row, i) in visible" :key="row.employee" :data-employee="row.employee"
                v-memo="[row,row.version,busy,i,active?.i===row.index ? active : null]">
              <th class="st-person" scope="row" :title="row.note">
                <button v-if="sheet.can_edit_employment" type="button"
                        :aria-label="'Трудоустройство · ' + row.name" :disabled="busy"
                        title="Изменить трудоустройство" @click="$emit('employment',{employee:row.employee})">
                  <q-icon name="edit" size="16px" />
                </button>
                <span>{{row.name}}</span>
                <small :class="{'st-missing':!row.employer}">
                  {{row.employer || 'Нет работодателя'}}{{row.hired_on ? ' · ' + shortDate(row.hired_on) : ''}}
                </small>
                <small v-if="row.note">{{row.note}}</small>
              </th>
              <td v-for="c in row.cells" :key="c.day" :data-day="c.day"
                  :class="['st-' + c.status, {'st-weekend':days[c.j].weekend, 'st-locked':c.locked,
                          'st-active':active===c, 'st-edited':changed(c), 'st-invalid':!Number.isFinite(c.minutes)}]">
                <input class="st-hours" :value="c.text" :data-cell="row.index+'-'+c.j"
                       :readonly="c.locked || busy" :tabindex="c.locked ? -1 : 0"
                       :aria-label="describe(c)" :title="title(c)" :aria-invalid="!Number.isFinite(c.minutes)"
                       inputmode="decimal" autocomplete="off" spellcheck="false"
                       @focus="active=c; $event.target.select()" @input="write(c,$event.target.value)"
                       @blur="format(c)" @keydown="navigate($event,c,i)" @paste="paste($event,c,i)" />
              </td>
              <td class="st-total">{{hours(totals.employees[row.index])}}</td>
            </tr>
            <tr v-if="!visible.length"><th class="st-person" scope="row">Нет совпадений</th></tr>
          </tbody>
          <tfoot><tr>
            <th class="st-person" scope="row">Итого, ч</th>
            <td v-for="(m, j) in totals.days" :key="j">{{hours(m)}}</td>
            <td class="st-total">{{hours(totals.all)}}</td>
          </tr></tfoot>
        </table>
      </div>
      <div class="st-footer">
        <div class="st-legend">
          <span class="st-ok">✓ Подтверждено {{hours(totals.approved)}} ч</span>
          <span class="st-pending">● Черновик</span>
          <span class="st-changes">Изменено {{dirty}}</span>
        </div>
        <q-btn outline no-caps color="primary" icon="save" label="Сохранить черновик"
               :disable="blocked || !totals.changed.length" @click="prepare(false)" />
        <q-btn no-caps unelevated color="primary" icon="done_all" label="Сохранить и подтвердить"
               :disable="blocked || !totals.drafts.length" @click="prepare(true)" />
      </div>
      <q-dialog :model-value="!!confirmation" @update:model-value="v => {if (!v) confirmation=null}">
        <q-card v-if="confirmation" class="rag-card q-pa-md" style="width: 450px; max-width: 94vw">
          <div class="text-lg font-semibold">{{confirmation.approve ? 'Подтвердить явки?' : 'Удалить черновики?'}}</div>
          <template v-if="confirmation.approve">
            <p class="q-mt-sm">
              За {{shortDate(days[0].iso)}} — {{shortDate(days[days.length-1].iso)}} в расчёт войдут
              введённые часы и все доступные для правки черновики по видимым сотрудникам.
              Количество — {{totals.drafts.length}}, часов — {{hours(totals.drafts.reduce((s,c) => s+c.minutes, 0))}}.
            </p>
            <details v-for="group in approvals" :key="group.name">
              <summary style="cursor:pointer">{{group.name}} · {{hours(group.minutes)}} ч · Сотрудников {{group.people.size}}</summary>
              <ul style="max-height: 24vh; overflow-y: auto">
                <li v-for="[i, minutes] in group.people" :key="i">{{rows[i].name}} · {{hours(minutes)}} ч</li>
              </ul>
            </details>
          </template>
          <div v-if="totals.removed.length" class="q-mt-sm">
            Будут удалены черновики ({{totals.removed.length}}).
            <ul style="max-height: 28vh; overflow-y: auto"><li v-for="c in totals.removed" :key="c.i+'-'+c.j">{{describe(c)}}</li></ul>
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
