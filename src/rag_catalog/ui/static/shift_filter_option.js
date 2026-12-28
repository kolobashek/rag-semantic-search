// NiceGUI preserves opt.value (its original index) when filtering the list by text.
export default {
  inheritAttrs: false,
  props: {scope: Object, counts: Array},
  template: `
    <q-item v-bind="scope.itemProps" :aria-label="scope.opt.label" class="rag-counted-option">
      <q-item-section>{{ scope.opt.label }}</q-item-section>
      <q-item-section side>
        <span class="rag-filter-count" aria-hidden="true">{{ counts[scope.opt.value] }}</span>
      </q-item-section>
    </q-item>
  `,
};
