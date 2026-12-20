import { parameterRows, rowsToParameters, objectJson } from "../parameter-form.js";

export default {
  name: "RuntimeParameterEditor",
  props: { modelValue: { type: Object, default: () => ({}) }, defaults: { type: Object, default: () => ({}) },
    override: Boolean, disabled: Boolean, label: { type: String, default: "运行时参数" } },
  emits: ["update:modelValue", "validity", "dirty"],
  data() { return { rows: parameterRows(this.modelValue, this.defaults, this.override), error: "", advanced: JSON.stringify(this.modelValue, null, 2), emitted: "" }; },
  watch: {
    modelValue: { deep: true, handler(value) {
      const json = JSON.stringify(value);
      if (json === this.emitted) return;
      this.rows = parameterRows(value, this.defaults, this.override); this.advanced = JSON.stringify(value, null, 2);
      this.error = ""; this.$emit("validity", "");
    } },
  },
  methods: {
    publish() {
      this.$emit("dirty");
      try {
        const value = rowsToParameters(this.rows);
        this.error = ""; this.emitted = JSON.stringify(value); this.advanced = JSON.stringify(value, null, 2);
        this.$emit("validity", ""); this.$emit("update:modelValue", value);
      } catch (error) { this.error = error.message; this.$emit("validity", this.error); }
    },
    add() { this.rows.push({ name: "", type: "string", value: "", inherited: false, hasDefault: false }); this.publish(); },
    remove(index) { this.rows.splice(index, 1); this.publish(); },
    toggle(row, enabled) {
      row.inherited = !enabled;
      if (!enabled) Object.assign(row, parameterRows({}, { [row.name]: this.defaults[row.name] }, true)[0]);
      this.publish();
    },
    changeType(row) { row.value = { number: "0", boolean: "true", string: "", json: "{}" }[row.type]; this.publish(); },
    applyAdvanced() {
      this.$emit("dirty");
      try {
        const value = objectJson(this.advanced);
        const rows = parameterRows(value, this.defaults, this.override);
        rowsToParameters(rows); this.rows = rows; this.publish();
      } catch (error) { this.error = error.message; this.$emit("validity", this.error); }
    },
  },
  template: `<div class="wf-parameters" :aria-label="label">
    <p v-if="!rows.length" class="wf-hint">{{ override ? '沿用节点默认值。只添加需要覆盖的参数。' : '按执行节点约定添加参数，无需填写 JSON。' }}</p>
    <div v-for="(row,index) in rows" :key="index" class="wf-param-row" :class="{'wf-param-inherited':row.inherited}">
      <div class="wf-param-head"><input v-model="row.name" :aria-label="label + ' 参数名 ' + (index+1)" placeholder="参数名，如 angle" :disabled="disabled || (override && row.hasDefault)" @input="publish" />
        <label v-if="override && row.hasDefault" class="wf-param-toggle"><input type="checkbox" :checked="!row.inherited" :disabled="disabled" @change="toggle(row,$event.target.checked)" />覆盖</label>
        <button v-else type="button" class="wf-icon-button" :aria-label="'删除参数 ' + (row.name || index+1)" :disabled="disabled" @click="remove(index)">×</button></div>
      <div class="wf-param-value"><select v-model="row.type" :aria-label="label + ' 类型 ' + (index+1)" :disabled="disabled || row.inherited" @change="changeType(row)"><option value="string">文字</option><option value="number">数字</option><option value="boolean">开关</option><option value="json">对象 / 列表</option></select>
        <select v-if="row.type === 'boolean'" v-model="row.value" :aria-label="label + ' 值 ' + (index+1)" :disabled="disabled || row.inherited" @change="publish"><option value="true">开启</option><option value="false">关闭</option></select>
        <textarea v-else-if="row.type === 'json'" v-model="row.value" :aria-label="label + ' 值 ' + (index+1)" rows="3" :disabled="disabled || row.inherited" @input="publish"></textarea>
        <input v-else v-model="row.value" :type="row.type === 'number' ? 'number' : 'text'" step="any" :aria-label="label + ' 值 ' + (index+1)" :disabled="disabled || row.inherited" placeholder="参数值" @input="publish" /></div>
      <small v-if="row.inherited" class="wf-hint">使用节点默认值</small>
    </div>
    <p v-if="error" class="wf-param-error" role="alert">{{ error }}</p>
    <button type="button" class="wf-command" :disabled="disabled" @click="add">＋ 添加参数</button>
    <details class="wf-details"><summary>高级：JSON 编辑</summary><textarea v-model="advanced" :aria-label="label + ' JSON'" rows="5" :disabled="disabled" @input="applyAdvanced"></textarea></details>
  </div>`,
};
