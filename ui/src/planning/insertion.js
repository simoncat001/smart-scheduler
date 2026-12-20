import { createRequestId } from "../request-id.js";
import Modal from "./modal.js";
import DeadlineField from "./deadline-field.js";
import { deadlineChange } from "./model.js";

export default {
  components: { Modal, DeadlineField },
  props: { resources: Array, busy: Boolean, error: String },
  emits: ["close", "insert"],
  data() { return { name: "", resourceIds: [], duration: 45, priority: 10, deadline: "" }; },
  methods: {
    submit() {
      if (!this.resourceIds.length || !this.name.trim()) return;
      this.$emit("insert", {
        id: "extra-" + createRequestId(), name: this.name.trim(), resource_ids: this.resourceIds,
        duration: this.duration, priority: this.priority,
        ...(this.deadline && deadlineChange(this.deadline)),
      });
    },
  },
  template: `
    <Modal heading="模拟插队" :busy="busy" @close="$emit('close')">
      <form class="pc-stack" @submit.prevent="submit">
        <p>加入一项临时任务，查看其对其他任务的影响。插队模拟不会创建实验，不能应用到实时队列。</p>
        <label>临时任务名<input required v-model.trim="name" maxlength="120" placeholder="例如，紧急薄膜复测" /></label>
        <fieldset class="pc-stack"><legend>候选设备（1–16 台）</legend>
          <label class="pc-check" v-for="resource in resources" :key="resource.id">
            <input type="checkbox" v-model="resourceIds" :value="resource.id" :disabled="resourceIds.length >= 16 && !resourceIds.includes(resource.id)" />{{ resource.name }}
          </label>
        </fieldset>
        <div class="pc-pair">
          <label>优先级 1–10<input required type="number" min="1" max="10" v-model.number="priority" /></label>
          <label>耗时（分钟）<input required type="number" min="1" max="525600" v-model.number="duration" /></label>
        </div>
        <DeadlineField v-model="deadline" />
        <p v-if="error" class="pc-error" role="alert">{{ error }}</p>
        <button class="pc-btn primary" :disabled="!resourceIds.length || !name.trim() || busy">预览插队影响</button>
      </form>
    </Modal>`,
};
