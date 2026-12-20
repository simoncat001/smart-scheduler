import { CONFIG_LABELS, objectJson, parameterType } from "../parameter-form.js";

const ENUM_LABELS = { execute: "执行", manage_db: "数据管理平台", ellipsometer: "椭偏仪", artifact: "数据文件", all_success: "全部成功后继续",
  eq: "等于", ne: "不等于", gt: "大于", gte: "大于等于", lt: "小于", lte: "小于等于", in: "包含于" };

export default {
  name: "NodeConfigForm",
  props: { modelValue: String, schema: Object, disabled: Boolean },
  emits: ["update:modelValue", "validity", "dirty"],
  data() { return { buffers: {}, fieldErrors: {}, fieldTypes: {} }; },
  computed: {
    value() { try { return objectJson(this.modelValue); } catch { return {}; } },
    fields() {
      const properties = this.schema?.properties || Object.fromEntries(Object.keys(this.value).map(key => [key, {}]));
      return Object.entries(properties).map(([key, schema]) => {
        const variants = schema.anyOf?.filter(item => item.type && item.type !== "null") || [];
        const variant = variants[0] || schema;
        const value = this.value[key] ?? schema.default ?? "";
        return { key, label: CONFIG_LABELS[key] || schema.title || key, schema: variant, value,
          dynamic: Boolean(schema.$ref || variants.length > 1),
          type: this.fieldTypes[key] || variant.type || parameterType(value), options: variant.enum,
          required: this.schema?.required?.includes(key) };
      });
    },
  },
  methods: {
    enumLabel(value) { return ENUM_LABELS[value] || value; },
    changeValueType(field, type) {
      this.fieldTypes[field.key] = type; delete this.buffers[field.key];
      this.update({ ...field, type }, { number: "0", boolean: "true", string: "", json: "[]" }[type]);
    },
    update(field, raw) {
      this.$emit("dirty");
      const value = { ...this.value };
      if (raw === "" && !field.required) delete value[field.key];
      else if (["integer", "number"].includes(field.type)) value[field.key] = raw === "" ? "" : Number(raw);
      else if (field.type === "boolean") value[field.key] = raw === "true";
      else if (["object", "array", "json"].includes(field.type)) {
        this.buffers[field.key] = raw;
        try { value[field.key] = JSON.parse(raw); }
        catch { this.fieldErrors[field.key] = `${field.label || field.key} 的 JSON 格式不正确`; this.$emit("validity", Object.values(this.fieldErrors).join("；")); return; }
      } else value[field.key] = raw;
      delete this.fieldErrors[field.key]; this.$emit("validity", Object.values(this.fieldErrors).join("；"));
      this.$emit("update:modelValue", JSON.stringify(value, null, 2));
    },
    advancedInput(raw) {
      this.buffers = {}; this.fieldErrors = {}; this.fieldTypes = {}; this.$emit("validity", "");
      this.$emit("update:modelValue", raw);
    },
  },
  template: `<div class="wf-config-form">
    <label v-for="field in fields" :key="field.key" class="wf-field">{{ field.label }}
      <select v-if="field.dynamic" :value="field.type" :aria-label="field.label + ' 类型'" :disabled="disabled" @change="changeValueType(field,$event.target.value)"><option value="string">文字</option><option value="number">数字</option><option value="boolean">开关</option><option value="json">对象 / 列表</option></select>
      <select v-if="field.options" :value="field.value" :disabled="disabled" @change="update(field,$event.target.value)"><option v-if="!field.required" value="">使用默认值</option><option v-for="option in field.options" :value="option" :key="option">{{ enumLabel(option) }}</option></select>
      <select v-else-if="field.type === 'boolean'" :value="String(field.value)" :aria-label="field.label" :disabled="disabled" @change="update(field,$event.target.value)"><option value="true">开启</option><option value="false">关闭</option></select>
      <textarea v-else-if="['object','array','json'].includes(field.type)" :value="buffers[field.key] ?? JSON.stringify(field.value)" rows="2" :disabled="disabled" @input="update(field,$event.target.value)"></textarea>
      <textarea v-else-if="field.key === 'instruction'" :value="field.value" rows="5" :maxlength="field.schema.maxLength" :disabled="disabled" placeholder="描述希望分析的问题，模型会根据数据选择可视化方式" @input="update(field,$event.target.value)"></textarea>
      <input v-else-if="field.key === 'value_path'" :value="field.value" :disabled="disabled" :maxlength="field.schema.maxLength" placeholder="例如 metrics.hardness_gpa，留空使用判断字段本身" @input="update(field,$event.target.value)" />
      <input v-else :value="field.value" :type="['integer','number'].includes(field.type) ? 'number' : 'text'" :step="field.type === 'integer' ? '1' : 'any'" :min="field.schema.minimum" :max="field.schema.maximum" :maxlength="field.schema.maxLength" :disabled="disabled" @input="update(field,$event.target.value)" />
    </label>
    <p v-if="Object.values(fieldErrors).length" class="wf-param-error" role="alert">{{ Object.values(fieldErrors).join('；') }}</p>
    <details class="wf-details"><summary>高级：配置 JSON</summary><label class="wf-field">配置 JSON<textarea :value="modelValue" aria-label="配置 JSON" rows="5" :disabled="disabled" @input="advancedInput($event.target.value)"></textarea></label><details><summary>配置结构</summary><pre>{{ JSON.stringify(schema || {},null,2) }}</pre></details></details>
  </div>`,
};
