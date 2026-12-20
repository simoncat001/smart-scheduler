import { ArrowUp, LoaderCircle } from "lucide-vue-next";

export default {
  name: "AssistantComposer",
  components: { ArrowUp, LoaderCircle },
  props: {
    modelValue: { type: String, required: true },
    label: { type: String, required: true },
    placeholder: { type: String, required: true },
    action: { type: String, required: true },
    pendingLabel: { type: String, required: true },
    maxlength: { type: Number, required: true },
    pending: Boolean,
    disabled: Boolean,
    error: String,
  },
  emits: ["update:modelValue", "send"],
  computed: {
    canSend() { return !this.pending && !this.disabled && Boolean(this.modelValue.trim()); },
    shortcut() { return /mac/i.test(navigator.platform) ? "⌘ Enter" : "Ctrl Enter"; },
  },
  methods: {
    focus() { this.$refs.input.focus({ preventScroll: true }); },
    send() { if (this.canSend) this.$emit("send"); },
    shortcutSend(event) {
      if (event.key !== "Enter" || !(event.metaKey || event.ctrlKey) || event.isComposing || event.keyCode === 229) return;
      event.preventDefault();
      if (!event.repeat) this.send();
    },
  },
  template: `
    <div class="chat-compose-area">
      <p v-if="error" class="chat-composer-error" role="alert">{{ error }}</p>
      <form class="chat-composer" @submit.prevent="send">
        <textarea ref="input" :value="pending ? '' : modelValue" :aria-label="label"
          :maxlength="maxlength" rows="2" :placeholder="placeholder" :readonly="pending || disabled"
          @input="$emit('update:modelValue', $event.target.value)" @keydown="shortcutSend"></textarea>
        <div class="chat-composer-bar">
          <span class="chat-shortcut"><kbd>{{ shortcut }}</kbd> 发送</span>
          <button type="submit" class="chat-send" :disabled="!canSend">
            <LoaderCircle v-if="pending" class="chat-spinner" :size="16" aria-hidden="true" />
            <ArrowUp v-else :size="16" aria-hidden="true" />
            {{ pending ? pendingLabel : action }}
          </button>
        </div>
      </form>
    </div>`,
};
