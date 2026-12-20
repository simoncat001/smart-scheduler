import { X } from "lucide-vue-next";

export default {
  components: { X },
  props: { heading: String, busy: Boolean },
  emits: ["close"],
  mounted() { this.$refs.dialog.showModal(); },
  beforeUnmount() { this.$refs.dialog.close(); },
  template: `
    <dialog ref="dialog" class="pc-modal" :aria-label="heading" @cancel.prevent="!busy && $emit('close')">
      <header class="pc-row"><h2>{{ heading }}</h2>
        <button type="button" aria-label="关闭" class="pc-icon" :disabled="busy" @click="$emit('close')"><X :size="18" /></button>
      </header>
      <slot />
    </dialog>`,
};
