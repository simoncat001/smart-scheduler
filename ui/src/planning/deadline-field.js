import { beijingInput } from "./model.js";

export default {
  inject: ["planningTime"],
  props: { modelValue: String, label: { type: String, default: "截止时间（北京时间）" } },
  emits: ["update:modelValue"],
  methods: {
    preset(key) {
      const now = this.planningTime();
      // A minute-only input must not turn a full hour into a 59-minute deadline.
      if (key === "hour") return beijingInput(new Date(Math.ceil(now / 60_000) * 60_000).toISOString(), 60);
      const anchor = new Date(now).toISOString();
      const evening = beijingInput(anchor, key === "tomorrow" ? 1440 : 0).slice(0, 10) + "T18:00";
      return beijingInput(anchor) < evening ? evening : "";
    },
    choose(key) {
      const value = this.preset(key);
      if (value) this.$emit("update:modelValue", value);
    },
  },
  template: `
    <div class="pc-deadline">
      <label>{{ label }}<input type="datetime-local" :aria-label="label" :value="modelValue"
        @input="$emit('update:modelValue', $event.target.value)" /></label>
      <div>
        <button type="button" class="pc-link" @click="choose('hour')">1 小时后</button>
        <button v-if="preset('today')" type="button" class="pc-link" @click="choose('today')">今天 18:00</button>
        <button type="button" class="pc-link" @click="choose('tomorrow')">明天 18:00</button>
        <button type="button" v-if="modelValue" class="pc-link" @click="$emit('update:modelValue', '')">清除</button>
      </div>
    </div>`,
};
