// Keep dates as civil days. UTC arithmetic avoids daylight-saving and local timezone shifts.
function day(value) {
  const local = /^(\d{1,2})[./](\d{1,2})[./](\d{4})$/.exec(value.trim());
  const iso = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value.trim());
  if (!local && !iso) return null;
  const [y, m, d] = (local ? [local[3], local[2], local[1]] : iso.slice(1)).map(Number);
  const date = new Date(Date.UTC(y, m - 1, d));
  return y >= 1000 && date.getUTCFullYear() === y && date.getUTCMonth() === m - 1 &&
    date.getUTCDate() === d ? date : null;
}

function display(date) {
  return date.toISOString().slice(0, 10).split('-').reverse().join('.');
}

function minutes(value) {
  const raw = value.trim().replace(',', '.');
  if (!raw) return 0;
  const clock = /^(\d{1,2}):([0-5]\d)$/.exec(raw);
  if (clock) {
    const n = 60 * Number(clock[1]) + Number(clock[2]);
    return n <= 1440 ? n : NaN;
  }
  if (!/^(?:\d+(?:\.\d{0,12})?|\.\d{1,12})$/.test(raw)) return NaN;
  // Scale before multiplying so half-minute values such as 1.025 round up exactly.
  const [whole, fraction = ''] = raw.split('.');
  const scale = 10 ** fraction.length;
  const ticks = Number(whole) * scale + Number(fraction);
  return ticks <= 24 * scale ? Math.round(ticks * 60 / scale) : NaN;
}

function clockText(n) {
  return isNaN(n) ? '—' : Math.floor(n / 60) + ':' + String(n % 60).padStart(2, '0');
}

const meterKeys = ['meter_start','meter_hours','meter_end'];
const units = value => /^\d{1,10}([.,]\d{1,4})?$/.test(value) ?
  Math.round(Number(value.replace(',', '.')) * 10000) : NaN;
const reading = n => Number.isSafeInteger(n) ? String(n / 10000).replace('.', ',') : '';

function calculate(row, previous) {
  const start = row.meter_start || previous || '';
  const work = Math.round(minutes(row.hours) * 10000 / 60);
  const from = units(start);
  const amount = row.meter_end ? units(row.meter_end) - from : row.meter_hours ? units(row.meter_hours) : work;
  return {
    meter_start: start,
    meter_hours: row.meter_hours || (start ? reading(amount) : ''),
    meter_end: row.meter_end || reading(from + amount),
    carry: !!start && !row.meter_start,
  };
}

const columns = [
  ['work_date', 'Дата', 148], ['shift_number', 'Смена', 68], ['waybill_number', '№ путевого', 103],
  ['employee', 'Фактически отработал', 230], ['hours', 'Работа, ч', 88], ['repair_hours', 'Ремонт, ч', 87],
  ['equipment', 'Техника / госномер', 205], ['workplace', 'Объект', 172],
  ['partner', 'Контрагент', 170], ['organization', 'Организация', 155],
  ['meter_start', 'Мч, начало', 110], ['meter_hours', 'Наработка, мч', 126], ['meter_end', 'Мч, конец', 105],
  ['breaks', 'Перерыв, ч', 98], ['trip_count', 'Рейсы', 80], ['time_from', 'Начало', 84], ['time_to', 'Конец', 84],
];
const commonKeys = ['organization', 'workplace', 'partner', 'equipment'];
const personal = ['waybill_number', 'employee', 'hours', 'repair_hours', 'trip_count', 'breaks', 'time_from', 'time_to'];

function blank(common) {
  return {...Object.fromEntries(columns.map(([key]) => [key, ''])), shift_number: '1', ...common};
}

const draftEvent = 'waybill-drafts-changed';
const draftPrefix = owner => 'waybill-grid:v1:' + encodeURIComponent(owner) + ':';
const refs = initial => initial.map(row => [row.id, row.revision]);
const cellData = row => Object.fromEntries(columns.map(([k]) => [k, row[k]]));
const validCells = (row, keys) => row && keys.every(k => typeof row[k] === 'string');

export default {
  props: {choices: Object, aliases: Object, initial: Array, limit: Number, id: String, owner: String, org: String,
          inbox: Boolean, organizations: Object, restore: String},
  emits: ['save', 'cancel', 'history', 'resume'],
  data() {
    if (this.inbox) return {drafts: [], storageError: false};
    const common = Object.fromEntries(commonKeys.map(k => [k, this.choices[k].length === 1 ? this.choices[k][0] : '']));
    return {
      lastSnapshot: null, baseline: null,
      draftKey: '', lastCopy: '', restored: false, storageError: false, stopped: false, uncertain: false,
      common, commonKeys, columns, titles: Object.fromEntries(columns),
      options: {...this.choices}, editing: this.initial.length > 0,
      rows: this.initial.length ? this.initial.map(row => ({...row})) : Array.from({length: 20}, () => blank(common)),
      anchor: null, perDay: 2, undo: null, issues: {}, notice: '', closing: false, saving: false,
      selected: new Set(), lastCheck: null, bulkKey: '', bulkValue: '', bulkOpen: false,
      readings: [], serial: 0, pending: false, timer: null, failedRead: false, activeRow: 0, activeKey: '',
    };
  },
  computed: {
    snapshot() {
      if (this.inbox) return '';
      return JSON.stringify({org:this.org, refs:refs(this.initial), common:this.common,
                             rows:this.rows.map(cellData), perDay:this.perDay, uncertain:this.uncertain});
    },
    queries() {
      if (this.inbox) return [];
      const queries = [];
      this.rows.forEach((row, i) => {
        const date = day(row.work_date);
        if (date && row.equipment && /^[123]$/.test(row.shift_number) && (this.editing || this.modified(row,i))) {
          queries.push({i, day:date.toISOString().slice(0,10), shift:Number(row.shift_number), equipment:row.equipment});
        }
      });
      return queries.sort((a,b) => a.day.localeCompare(b.day) || a.shift-b.shift);
    },
    queryKey() { return JSON.stringify(this.queries); },
    counters() {
      const latest = new Map(), values = {};
      this.queries.forEach(({i, day, shift, equipment}, index) => {
        const row = this.rows[i], saved = this.readings[index], local = latest.get(equipment);
        const order = day + ':' + shift;
        const prior = saved && (!local || saved.order >= local.order) ? saved : local;
        const value = row.meter_locked || (this.editing && !this.modified(row, i)) ?
          Object.fromEntries(meterKeys.map(k => [k, row[k]])) :
          calculate(row, prior && prior.order < order ? prior.end : '');
        values[i] = value;
        latest.set(equipment, {order, end:local?.order === order ? '' : value.meter_end});
      });
      return values;
    },
    targets() {
      return this.rows.map((_, i) => i).filter(i => !this.selected.size || this.selected.has(i));
    },
    changed() {
      const result = [];
      this.rows.forEach((row, i) => {
        if (this.modified(row,i)) result.push({...row, ...this.counters[i], position:i+1});
      });
      return result;
    },
    hasAssigned() {
      return this.initial.some(row => row.assigned_employee || row.assigned_equipment);
    },
    plan() {
      if (this.anchor === null || this.anchor >= this.rows.length - 1) return [];
      const row = this.rows[this.anchor], date = day(row.work_date), shift = Number(row.shift_number);
      if (!date || ![1, 2, 3].includes(shift) || shift > this.perDay) return [];
      const result = [];
      for (let i = this.anchor + 1; i < this.rows.length; i++) {
        const offset = shift - 1 + i - this.anchor;
        const next = new Date(+date + Math.floor(offset / this.perDay) * 86400000);
        if (next.getUTCFullYear() > 9999) return [];
        result.push({work_date: display(next), shift_number: String(1 + offset % this.perDay)});
      }
      return result;
    },
    preview() {
      const sample = this.plan.slice(0, 2);
      if (this.plan.length > 3) sample.push(null);
      if (this.plan.length > 2) sample.push(this.plan.at(-1));
      return sample.map(r => r ? r.work_date + ' · смена ' + r.shift_number : '…').join(' → ');
    },
    firstIssue() { return Number(Object.keys(this.issues)[0]); },
  },
  watch: {
    queryKey() { if (!this.inbox) this.requestPrevious(); },
    organizations() { if (this.inbox) this.listCopies(); },
    snapshot() { this.persist(); },
  },
  mounted() {
    if (this.inbox) {
      this.listCopies();
      window.addEventListener(draftEvent, this.listCopies);
      window.addEventListener('storage', this.listCopies);
      return;
    }
    this.baseline = this.snapshot;
    if (this.restore) this.recover();
    window.addEventListener('pagehide', this.persist);
    this.requestPrevious();
  },
  beforeUnmount() {
    if (this.inbox) {
      window.removeEventListener(draftEvent, this.listCopies);
      window.removeEventListener('storage', this.listCopies);
    } else {
      this.persist();
      window.removeEventListener('pagehide', this.persist);
      clearTimeout(this.timer);
    }
  },
  methods: {
    listCopies() {
      const prefix = draftPrefix(this.owner), drafts = [];
      this.storageError = false;
      try {
        for (const key of Object.keys(localStorage)) {
          if (!key.startsWith(prefix)) continue;
          try {
            const raw = localStorage.getItem(key), copy = JSON.parse(raw);
            if (!Object.hasOwn(this.organizations, copy.org)) continue;
            const first = copy.rows.find(row => row.work_date);
            drafts.push({key, raw, org:copy.org, refs:copy.refs, uncertain:copy.uncertain,
                         date:first?.work_date, count:copy.rows.length, time:copy.time});
          } catch { this.storageError = true; }
        }
      } catch { this.storageError = true; }
      this.drafts = drafts.sort((a,b) => b.time - a.time);
    },
    downloadCopy(copy) {
      // A stale journal revision must still be readable without submitting it again.
      const quote = value => {
        const text = String(value ?? '').replace(/[\r\n\t]/g, ' ');
        return /^\s*[=+@-]/.test(text) ? "'" + text : text;
      };
      const lines = [columns.map(([,title]) => title).join('\t'),
                     ...copy.rows.map(row => columns.map(([k]) => quote(row[k])).join('\t'))];
      const url = URL.createObjectURL(new Blob(['\uFEFF', lines.join('\r\n')], {type:'text/tab-separated-values'}));
      const link = document.createElement('a');
      link.href = url;
      link.download = 'putevye-' + Date.now() + '.tsv';
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 30000);
    },
    removeCopy(draft) {
      if (!window.confirm('Удалить эту копию из браузера? Восстановить её будет нельзя.')) return;
      try {
        if (localStorage.getItem(draft.key) === draft.raw) localStorage.removeItem(draft.key);
        this.listCopies();
      } catch { this.storageError = true; }
    },
    recover() {
      try {
        if (!this.restore.startsWith(draftPrefix(this.owner))) throw Error();
        const raw = localStorage.getItem(this.restore), copy = JSON.parse(raw);
        if (copy.org !== this.org || JSON.stringify(copy.refs) !== JSON.stringify(refs(this.initial)) ||
            !Array.isArray(copy.rows) || !copy.rows.length || copy.rows.length > this.limit ||
            (this.editing && copy.rows.length !== this.initial.length) ||
            !validCells(copy.common, commonKeys) || ![1,2,3].includes(copy.perDay) ||
            !copy.rows.every(row => validCells(row, columns.map(([k]) => k)))) throw Error();
        this.rows = copy.rows.map((row,i) => ({...this.initial[i], ...cellData(row)}));
        this.common = Object.fromEntries(commonKeys.map(k => [k, copy.common[k]]));
        this.perDay = copy.perDay;
        this.uncertain = !!copy.uncertain;
        this.draftKey = this.restore;
        this.lastCopy = raw;
        this.lastSnapshot = this.snapshot;
        this.restored = true;
      } catch {
        this.stopped = true;
        this.notice = 'Копию не удалось открыть. Закройте таблицу и проверьте список копий.';
      }
    },
    persist() {
      if (this.inbox || this.stopped || (!this.draftKey && this.snapshot === this.baseline)) return;
      try {
        if (!this.owner || !this.org) throw Error();
        if (!this.storageError && this.lastCopy && this.snapshot === this.lastSnapshot) return;
        // A second tab may have edited or saved this copy. Fork instead of overwriting it.
        if (!this.draftKey || localStorage.getItem(this.draftKey) !== this.lastCopy) {
          this.draftKey = draftPrefix(this.owner) + crypto.getRandomValues(new Uint32Array(4)).join('-');
        }
        const raw = JSON.stringify({...JSON.parse(this.snapshot), time:Date.now()});
        localStorage.setItem(this.draftKey, raw);
        this.lastCopy = raw;
        this.lastSnapshot = this.snapshot;
        this.storageError = false;
      } catch { this.storageError = true; }
    },
    acknowledge() {
      this.stopped = true;
      try {
        if (this.draftKey && localStorage.getItem(this.draftKey) === this.lastCopy)
          localStorage.removeItem(this.draftKey);
      } catch { this.storageError = true; }
      window.dispatchEvent(new Event(draftEvent));
      return true;
    },
    leave(discard) {
      if (discard) this.acknowledge();
      else {
        this.persist();
        if (this.storageError) return;
        window.dispatchEvent(new Event(draftEvent));
      }
      this.closing = false;
      this.$emit('cancel');
    },
    durationHint() {
      const value = this.rows[this.activeRow]?.[this.activeKey];
      if (['hours','repair_hours','breaks'].includes(this.activeKey) && value?.trim()) {
        const n = minutes(value);
        if (Number.isFinite(n)) return value + ' → ' + clockText(n) + ' (ч:мин)';
      }
      return 'Часы до ближайшей минуты · 9,5 = 9:30';
    },
    requestPrevious() {
      clearTimeout(this.timer);
      this.serial++;
      this.readings = [];
      this.failedRead = false;
      this.pending = this.queries.length > 0;
      if (this.pending) this.timer = setTimeout(() => {
        this.$emit('history', {serial:this.serial, queries:this.queries});
      }, 200);
    },
    previous(serial, readings) {
      if (serial !== this.serial) return;
      this.readings = readings || [];
      this.failedRead = !readings;
      this.pending = false;
    },
    modified(row,i) {
      if (this.editing) return columns.some(([k]) => row[k] !== this.initial[i][k]);
      return personal.some(k => row[k].trim()) || meterKeys.some(k => row[k].trim());
    },
    value(i, key) {
      return this.counters[i]?.[key] ?? this.rows[i][key];
    },
    patchFor(i, key, value) {
      const row = this.rows[i];
      const patch = {[key]:value};
      if (key === 'meter_start' && row.meter_hours) patch.meter_end = '';
      if (key === 'hours' && !row.meter_locked && row.meter_hours && row.meter_end &&
          units(row.meter_hours) === Math.round(minutes(row.hours) * 10000 / 60)) {
        patch.meter_hours = '';
        patch.meter_end = '';
      }
      if (key === 'meter_hours') patch.meter_end = '';
      if (key === 'meter_end') patch.meter_hours = '';
      if (key === 'equipment' && this.rows[i].equipment !== value) meterKeys.forEach(k => patch[k] = '');
      return patch;
    },
    input(i, key, value) {
      Object.assign(this.rows[i], this.patchFor(i,key,value));
      this.clearFeedback();
    },
    total(key) {
      const n = this.rows.reduce((s, row) => s + minutes(row[key]), 0);
      return clockText(n);
    },
    clearFeedback() { this.issues = {}; this.notice = ''; },
    check(i, e) {
      const start = e.shiftKey && this.lastCheck !== null ? this.lastCheck : i;
      for (let k = Math.min(start, i); k <= Math.max(start, i); k++) {
        if (e.target.checked) this.selected.add(k);
        else this.selected.delete(k);
      }
      this.lastCheck = i;
    },
    checkAll(checked) {
      this.selected = new Set(checked ? this.rows.map((_, i) => i) : []);
      this.lastCheck = null;
    },
    openBulk(key) {
      this.bulkKey = key;
      this.bulkValue = this.value(this.targets[0],key);
      if (this.choices[key]) this.options[key] = this.choices[key];
      this.bulkOpen = true;
    },
    applyBulk() {
      const k = this.bulkKey, value = (this.bulkValue || '').trim();
      if ((meterKeys.includes(k) || k === 'equipment') && this.targets.some(i => this.rows[i].meter_locked)) {
        this.notice = 'В выбранных строках есть показания из бланка. Исправьте их в самом путевом листе.';
      } else {
        this.apply(this.targets.map(i => [i, this.patchFor(i,k,value)]), this.titles[k]);
      }
      this.bulkOpen = false;
    },
    apply(entries, title) {
      const cells = [];
      for (const [i, patch] of entries) {
        for (const [key, value] of Object.entries(patch)) {
          if (this.rows[i][key] === value) continue;
          cells.push({i, key, before: this.rows[i][key], value});
          this.rows[i][key] = value;
        }
      }
      if (cells.length) this.undo = {title, cells};
      this.clearFeedback();
      this.anchor = null;
    },
    commonValue(key, value) {
      const prev = this.common[key];
      this.common[key] = value || '';
      this.rows.forEach((row,i) => { if (row[key] === prev) this.input(i, key, this.common[key]); });
      this.clearFeedback();
    },
    optionLabel(key, value) {
      const alias = key === 'equipment' && this.aliases?.[value];
      return alias ? alias + ' · ' + value : value;
    },
    filter(key, text, update) {
      const query = text.toLowerCase().replaceAll('ё', 'е');
      update(() => { this.options[key] = this.choices[key].filter(s =>
        this.optionLabel(key, s).toLowerCase().replaceAll('ё', 'е').includes(query)); });
    },
    resize(count) {
      if (!Number.isInteger(count) || count < 1 || count > this.limit) {
        this.notice = 'Количество строк: от 1 до ' + this.limit;
        return;
      }
      if (this.rows.slice(count).some(r => this.modified(r) || commonKeys.some(k => r[k] !== this.common[k]))) {
        this.notice = 'В конце таблицы есть заполненные строки. Очистите их перед сокращением.';
        return;
      }
      const old = this.rows.length;
      while (this.rows.length < count) this.rows.push(blank(this.common));
      this.rows.length = count;
      this.selected = new Set([...this.selected].filter(i => i < count));
      this.lastCheck = null;
      this.clearFeedback();
      this.undo = null;
      this.anchor = null;
      if (count > old && this.rows[old - 1].work_date) this.offer(old - 1);
    },
    offer(i) {
      const row = this.rows[i];
      this.anchor = null;
      if (!row.work_date) return;
      const date = day(row.work_date);
      if (!date) { this.notice = 'Строка ' + (i + 1) + ': проверьте дату ДД.ММ.ГГГГ'; return; }
      row.work_date = display(date);
      if (!/^[123]$/.test(row.shift_number)) {
        this.notice = 'Строка ' + (i + 1) + ': укажите смену 1, 2 или 3';
        return;
      }
      if (i === this.rows.length - 1) return;
      this.perDay = Math.max(this.perDay, Number(row.shift_number));
      this.anchor = i;
    },
    fill() {
      const start = this.anchor + 1;
      this.apply(this.plan.map((cell, j) => [start+j, cell]), 'даты и смены');
    },
    revert() {
      for (const {i, key, before, value} of this.undo.cells) {
        if (this.rows[i][key] === value) this.rows[i][key] = before;
      }
      this.anchor = null;
      this.undo = null;
      this.clearFeedback();
    },
    calendar(i, value) {
      this.clearFeedback();
      this.rows[i].work_date = value;
      this.offer(i);
    },
    commit(i, key) {
      const row = this.rows[i];
      row[key] = row[key].trim();
      if (key === 'work_date' || key === 'shift_number') this.offer(i);
      if (this.choices[key]) {
        const query = row[key].toLowerCase();
        let matches = this.choices[key].filter(s => s.toLowerCase() === query);
        if (key === 'equipment' && query && !matches.length) {
          matches = this.choices[key].filter(s => this.aliases?.[s]?.toLowerCase() === query);
        }
        if (matches.length === 1) row[key] = matches[0];
      }
    },
    focus(i, j) {
      const cell = this.$refs.body.querySelector('[data-cell="' + i + '-' + j + '"]');
      if (cell) {
        cell.focus({preventScroll: true});
        cell.select();
        cell.scrollIntoView({block: 'nearest', inline: 'nearest'});
      }
    },
    showMeters() {
      const i = Math.min(this.activeRow, this.rows.length - 1);
      const j = columns.findIndex(([k]) => k === 'meter_start');
      this.focus(i,j);
      this.$refs.body.querySelector('[data-cell="' + i + '-' + j + '"]')
        .scrollIntoView({block:'nearest', inline:'start'});
    },
    keydown(e, i, j) {
      if (e.isComposing) return;
      if (e.key === 'Enter') {
        e.preventDefault();
        this.focus(i + (e.shiftKey ? -1 : 1), j);
      } else if (e.ctrlKey && e.code === 'KeyD' && i > 0) {
        e.preventDefault();
        const key = columns[j][0];
        if (this.rows[i].meter_locked && (meterKeys.includes(key) || key === 'equipment')) return;
        this.input(i, key, this.value(i-1,key));
        this.clearFeedback();
        this.commit(i, key);
      }
    },
    paste(e, i, j) {
      const text = e.clipboardData.getData('text/plain');
      if (!/[\t\r\n]/.test(text)) return;
      e.preventDefault();
      const block = text.replace(/\r\n?/g, '\n').replace(/\n$/, '').split('\n').map(line => line.split('\t'));
      if (block.some((line,r) => this.rows[i+r]?.meter_locked && line.some((_,c) =>
          ['equipment', ...meterKeys].includes(columns[j+c]?.[0])))) {
        this.notice = 'Вставка затрагивает показания из бланка. Данные не изменены.';
        return;
      }
      if (i + block.length > (this.editing ? this.rows.length : this.limit) ||
          block.some(line => j + line.length > columns.length)) {
        this.notice = 'Вставка выходит за границы таблицы. Данные не изменены.';
        return;
      }
      if (i + block.length > this.rows.length) this.resize(i + block.length);
      this.clearFeedback();
      this.anchor = null;
      if (j < 2) this.undo = null;
      block.forEach((line, r) => line.forEach((value, c) => {
        const key = columns[j + c][0];
        this.input(i+r, key, value.trim());
        if (this.choices[key]) this.commit(i+r, key);
      }));
      if (j < 2) this.offer(i + block.length - 1);
    },
    submit() {
      if (this.stopped || !this.changed.length || this.saving || this.pending || this.failedRead) return;
      if (this.uncertain && !window.confirm('Проверьте журнал. Предыдущая отправка могла пройти. Отправить снова?')) return;
      this.saving = true;
      this.uncertain = true;
      this.persist();
      this.$emit('save', {rows: this.changed});
    },
    failed(issues) {
      this.saving = false;
      this.uncertain = false;
      this.issues = issues;
      if (this.firstIssue) this.$nextTick(() => this.focus(this.firstIssue - 1, 0));
    },
    dismiss() {
      if (this.lastCopy || this.storageError || this.snapshot !== this.baseline) this.closing = true;
      else this.$emit('cancel');
    },
  },
  template: `
  <div v-if="inbox" v-show="drafts.length || storageError" class="w-full">
    <div v-if="storageError" class="text-negative">Не удалось прочитать все локальные копии таблиц.</div>
    <div v-for="d in drafts" :key="d.key" class="row items-center gap-2 q-pa-xs">
      <q-icon name="restore" color="primary" size="20px" />
      <strong>{{d.refs.length ? 'Правка черновиков' : 'Незавершённая таблица'}}</strong>
      <span>{{organizations[d.org]}} · {{d.date || 'без даты'}} · {{d.count}} стр. · {{new Date(d.time).toLocaleString('ru-RU')}}</span>
      <span v-if="d.uncertain" class="text-warning">Нет подтверждения записи. Сверьте с журналом.</span>
      <q-btn flat dense no-caps color="primary" label="Продолжить" @click="$emit('resume',{key:d.key,org:d.org,refs:d.refs})" />
      <q-btn flat dense no-caps label="Скачать таблицу" @click="downloadCopy(JSON.parse(d.raw))" />
      <q-btn flat dense icon="delete_outline" aria-label="Удалить локальную копию" @click="removeCopy(d)" />
    </div>
  </div>
  <div v-else class="rag-grid" :aria-busy="saving">
    <div class="sg-bar">
      <q-icon name="table_chart" size="24px" color="primary" />
      <strong>{{editing ? 'Правка черновиков' : 'Табличный ввод путевых'}}</strong>
      <span class="sg-dim">{{rows.length}} стр.</span>
      <q-btn dense flat no-caps icon="speed" label="Моточасы" @click="showMeters" />
      <span v-if="storageError" class="text-negative" role="alert">Нет локальной копии последних правок. Не закрывайте таблицу!</span>
      <q-btn v-if="storageError" flat dense no-caps label="Скачать таблицу" @click="downloadCopy({rows})" />
      <span v-else-if="lastCopy" class="sg-dim">{{restored ? 'Восстановлено · ' : ''}}Сохранено в браузере</span>
      <q-spinner v-if="pending" size="18px" />
      <q-btn v-if="failedRead" dense flat no-caps color="negative" label="Повторить запрос показаний" @click="requestPrevious" />
      <q-space />
      <q-btn v-if="selected.size" flat dense no-caps icon="deselect" :label="'Снять выделение: '+selected.size"
        @click="checkAll(false)" />
      <q-btn v-if="undo" flat dense no-caps icon="undo" :label="'Отменить: '+undo.title" :disable="saving" @click="revert" />
      <q-btn flat round dense icon="close" aria-label="Закрыть таблицу" :disable="saving" @click="dismiss" />
    </div>
    <div v-if="!editing" class="sg-common" :inert="saving || stopped">
      <q-select v-for="k in commonKeys" :key="k" dense outlined clearable use-input fill-input hide-selected
        :model-value="common[k] || null" @update:model-value="v => commonValue(k, v)"
        :label="titles[k]" :options="options[k]" :input-debounce="80"
        :option-label="v => optionLabel(k, v)" @filter="(v, update) => filter(k, v, update)">
        <template #no-option><q-item><q-item-section>Нет совпадений</q-item-section></q-item></template>
      </q-select>
      <label class="sg-count">Строк
        <input type="number" min="1" :max="limit" :value="rows.length" aria-label="Количество строк"
          @change="e => { resize(Number(e.target.value)); e.target.value = rows.length }" @keydown.enter="$event.target.blur()" />
        <span class="q-ml-xs">из {{limit}}</span>
      </label>
    </div>
    <div v-if="anchor !== null" class="sg-plan" role="region" aria-label="Продолжение дат" :inert="saving || stopped">
      <strong>Заполнить даты и смены ниже? Строки {{anchor+2}}–{{rows.length}}</strong>
      <label>Смен в сутки
        <select v-model.number="perDay" aria-label="Смен в сутки">
          <option v-for="n in 3" :key="n" :value="n" :disabled="n < Number(rows[anchor].shift_number)">{{n}}</option>
        </select>
      </label>
      <span>{{preview}}</span>
      <q-space />
      <q-btn dense no-caps unelevated color="primary" label="Заполнить ниже" :disable="!plan.length" @click="fill" />
      <q-btn dense no-caps flat label="Оставить как есть" @click="anchor = null" />
    </div>
    <div v-if="notice || firstIssue" class="sg-alert" role="alert">
      {{notice || ('Не сохранено. Строка ' + firstIssue + ': ' + issues[firstIssue])}}
    </div>
    <div class="sg-scroll" :inert="saving || stopped">
      <table aria-label="Путевые листы">
        <thead><tr>
          <th><label class="sg-pick"><input type="checkbox" aria-label="Выбрать все строки"
            :checked="selected.size===rows.length" :indeterminate="selected.size>0 && selected.size<rows.length"
            @change="checkAll($event.target.checked)" />№</label></th>
          <th v-for="[k, title, width] in columns" :key="k" :class="{'sg-meter':k.startsWith('meter_')}"
            :style="{minWidth:width+'px'}">
            <button type="button" class="sg-heading" :aria-label="'Заполнить: '+title" @click="openBulk(k)">
              {{title}}<q-icon name="arrow_drop_down" size="18px" />
              <q-tooltip>{{selected.size ? 'Заполнить отмеченные строки: '+selected.size : 'Заполнить весь столбец'}}</q-tooltip>
            </button>
          </th>
          <th v-if="hasAssigned">Отдельно для заказчика</th>
        </tr></thead>
        <tbody ref="body">
          <template v-for="(row,i) in rows" :key="i">
            <tr :class="{'sg-invalid':issues[i+1],'sg-selected':selected.has(i)}">
              <th :title="editing ? 'Смена №' + row.id : ''"><label class="sg-pick">
                <input type="checkbox" tabindex="-1" :aria-label="'Выбрать строку '+(i+1)" :checked="selected.has(i)"
                  @click="check(i,$event)" />{{i+1}}</label></th>
              <td v-for="([key,title,width],j) in columns" :key="key">
                <div class="sg-box">
                  <input class="sg-input" :value="value(i,key)" :data-cell="i+'-'+j" :aria-label="title+', строка '+(i+1)"
                    :readonly="row.meter_locked && (key.startsWith('meter_') || key==='equipment')"
                    :title="row.meter_locked && key.startsWith('meter_') ? 'Изменяется в бланке путевого листа' : value(i,key)"
                    :list="choices[key] ? id+'-'+key : null" autocomplete="off" spellcheck="false"
                    :inputmode="['shift_number','trip_count'].includes(key) ? 'numeric' : 'text'"
                    :placeholder="!i && !j ? 'дд.мм.гггг' : ''" @focus="activeRow=i; activeKey=key; $event.target.select()"
                    @input="input(i,key,$event.target.value)" @change="commit(i,key)" @keydown="keydown($event,i,j)" @paste="paste($event,i,j)" />
                  <template v-if="key==='work_date'">
                    <label class="sg-date" title="Открыть календарь">
                      <q-icon name="calendar_today" size="16px" />
                      <input type="date" tabindex="-1" :aria-label="'Календарь, строка '+(i+1)"
                        :value="row.work_date.split('.').reverse().join('-')" @change="calendar(i,$event.target.value)" />
                    </label>
                    <q-btn v-if="i+1 < rows.length" flat dense round size="sm" tabindex="-1" icon="south"
                      :aria-label="'Продолжить даты от строки '+(i+1)" @click="offer(i)">
                      <q-tooltip>Продолжить даты и смены ниже</q-tooltip>
                    </q-btn>
                  </template>
                </div>
              </td>
              <td v-if="hasAssigned" class="sg-assigned">{{[row.assigned_employee,row.assigned_equipment].filter(Boolean).join(' · ')}}</td>
            </tr>
            <tr v-if="issues[i+1]"><th>!</th><td :colspan="columns.length" class="sg-error">{{issues[i+1]}}</td></tr>
          </template>
        </tbody>
      </table>
    </div>
    <datalist v-for="(items,k) in choices" :id="id+'-'+k" :key="k">
      <option v-for="s in items" :value="s" :key="s" :label="k==='equipment' ? aliases?.[s] : null"></option>
    </datalist>
    <div class="sg-bar sg-bottom">
      <q-btn v-if="!editing" flat dense no-caps color="primary" icon="add" label="Строка"
        :disable="saving || rows.length===limit" @click="resize(rows.length+1); $nextTick(() => focus(rows.length-1,0))" />
      <span class="sg-dim">{{durationHint()}}</span>
      <span>Работа: <b>{{total('hours')}}</b></span><span>Ремонт: <b>{{total('repair_hours')}}</b></span>
      <q-space />
      <q-btn flat no-caps label="Отмена" :disable="saving" @click="dismiss" />
      <q-btn color="primary" unelevated no-caps icon="save" :label="'Сохранить черновики: '+changed.length"
        :loading="saving" :disable="stopped || !changed.length || pending || failedRead" @click="submit" />
    </div>
    <q-dialog v-model="bulkOpen">
      <q-card class="q-pa-md" style="width:430px;max-width:95vw">
        <q-card-section class="q-pa-sm">
          <div class="text-h6">{{selected.size ? 'Заполнить выбранные строки' : 'Заполнить весь столбец'}}</div>
          <div class="q-mb-md">Будет заменено значений: {{targets.length}}</div>
          <q-select v-if="choices[bulkKey]" v-model="bulkValue" :options="options[bulkKey]"
            outlined clearable autofocus use-input fill-input hide-selected :label="titles[bulkKey]"
            :option-label="v => optionLabel(bulkKey, v)" @filter="(v, update) => filter(bulkKey, v, update)" />
          <q-select v-else-if="bulkKey==='shift_number'" v-model="bulkValue" :options="['1','2','3']"
            outlined autofocus :label="titles[bulkKey]" />
          <q-input v-else v-model="bulkValue" outlined autofocus :label="titles[bulkKey]" clearable />
        </q-card-section>
        <q-card-actions align="right">
          <q-btn flat no-caps label="Отмена" @click="bulkOpen=false" />
          <q-btn color="primary" unelevated no-caps :label="'Заполнить: '+targets.length" @click="applyBulk" />
        </q-card-actions>
      </q-card>
    </q-dialog>
    <q-dialog v-model="closing">
      <q-card class="q-pa-md">
        <q-card-section>Закрыть таблицу? Данные ещё не записаны в журнал.</q-card-section>
        <q-card-actions align="right">
          <q-btn flat no-caps label="Вернуться" @click="closing=false" />
          <q-btn flat no-caps color="primary" label="Оставить в браузере" :disable="storageError" @click="leave(false)" />
          <q-btn flat no-caps color="negative" label="Удалить локальную копию" @click="leave(true)" />
        </q-card-actions>
      </q-card>
    </q-dialog>
  </div>`,
};
