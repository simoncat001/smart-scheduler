import { when, duration, taskLabel, deadlineChange, deadlineInput } from "./model.js";
import DeadlineField from "./deadline-field.js";

function edits({ task, board, deadline, priority, minutes }) {
  const changed = deadline ? deadline !== deadlineInput(task, board?.anchor)
    : task.deadline != null || Boolean(task.deadline_at);
  return {
    id: task.id,
    ...(priority !== task.priority && { priority }),
    ...(minutes !== task.duration && { duration: minutes }),
    ...(changed && deadlineChange(deadline)),
  };
}

export default {
  components: { DeadlineField },
  props: { board: Object, task: Object, busy: Boolean, inserted: Boolean, locked: Boolean, pending: Object },
  emits: ["select", "adjust", "remove", "resume", "edit"],
  data() {
    const pending = this.pending || {};
    const source = "deadline_at" in pending || "deadline" in pending ? pending : this.task;
    return { priority: pending.priority ?? this.task.priority, minutes: pending.duration ?? this.task.duration,
      deadline: deadlineInput(source, this.board.anchor) };
  },
  computed: {
    changes() { return edits(this); },
    entry() { return this.board.plan.entries.find(item => item.id === this.task.id); },
    baseline() { return this.board.plan.baseline.entries.find(item => item.id === this.task.id); },
    blocked() { return this.board.plan.blocked.find(item => item.id === this.task.id); },
    estimate() { return this.task.run_id && this.board.run_estimates?.find(item => item.run_id === this.task.run_id); },
    resource() { return this.board.resources.find(item => item.id === this.entry?.resource_id); },
    delta() { return this.baseline && this.entry ? this.entry.start - this.baseline.start : null; },
    source() {
      return { manual: "手动指定", history: "历史耗时中位数", timeout: "样本少于 3 条，采用执行超时值" }[this.task.duration_source]
        || (this.task.samples >= 3 ? "历史耗时中位数" : "");
    },
    dependencies() {
      const names = new Map(this.board.tasks.map(item => [item.id, item.name]));
      return this.task.depends_on?.map(id => names.get(id) || id).join("、");
    },
  },
  watch: {
    changes(value) { this.$emit("edit", value); },
  },
  methods: {
    when, duration, taskLabel,
    submit() { this.$emit("adjust", edits(this)); },
  },
  template: `
    <aside class="pc-inspector">
      <label>任务详情
        <select :value="task.id" :disabled="busy" @change="$emit('select', $event.target.value)">
          <option v-for="item in board.tasks" :value="item.id" :key="item.id">{{ taskLabel(item) }}</option>
        </select>
      </label>
      <div v-if="entry" class="pc-schedule">
        <b>{{ when(board.anchor, entry.start) }} – {{ when(board.anchor, entry.end, when(board.anchor, entry.start, 'date') === when(board.anchor, entry.end, 'date') ? 'time' : 'full') }}</b>
        <span>{{ resource?.name }}<template v-if="resource?.capacity > 1"> / {{ entry.slot }} 号位</template></span>
        <span v-if="delta" :class="delta < 0 ? 'good' : 'bad'">比{{ board.baseLabel }}{{ delta < 0 ? '提前' : '推迟' }} {{ duration(Math.abs(delta)) }}</span>
        <span v-else-if="delta === null && !inserted" class="good">{{ board.baseLabel }}中未排入</span>
        <span v-if="entry.slack != null" :class="entry.slack < 0 ? 'bad' : 'good'">
          {{ entry.slack < 0 ? '预计超期' : '交期余量' }} {{ duration(Math.abs(entry.slack)) }}
          <template v-if="entry.slack < 0"> · 最早 {{ when(board.anchor, entry.earliest_end) }} 完成</template>
        </span>
        <span v-if="entry.stress_end > entry.end" :class="{ bad: task.deadline != null && entry.stress_end > task.deadline }">
          按较长耗时推演，{{ when(board.anchor, entry.stress_end) }} 完成</span>
        <span>{{ entry.reason }}</span>
      </div>
      <p v-else class="pc-warning">未排入 · {{ blocked?.reason || '请检查可用设备和任务依赖。' }}</p>
      <div v-if="estimate" class="pc-run-estimate">
        <span>{{ estimate.name }}</span>
        <b>{{ estimate.end == null ? '流程完成时间待定' : '流程预计 ' + when(board.anchor, estimate.end) + ' 完成' }}</b>
        <small v-if="estimate.end == null || estimate.resource_delay">{{ estimate.reason }}</small>
      </div>
      <small v-if="!inserted">历史样本 {{ task.samples || 0 }} 条{{ source ? ' · ' + source : '' }}</small>
      <button v-if="task.high_duration > task.duration && !locked" class="pc-link" :disabled="busy"
        @click="$emit('adjust', { id: task.id, duration: task.high_duration })">按历史 P90（{{ duration(task.high_duration) }}）试排</button>
      <small v-if="dependencies">前置任务 · {{ dependencies }}</small>
      <button v-if="locked" class="pc-btn" :disabled="busy" @click="$emit('resume')">回到建议排程继续调整</button>
      <form v-else @submit.prevent="submit">
        <fieldset class="pc-stack" :disabled="busy">
        <div class="pc-pair">
          <label>优先级 1–10<input type="number" min="1" max="10" required v-model.number="priority" /></label>
          <label>耗时（分钟）<input type="number" min="1" max="525600" required v-model.number="minutes" /></label>
        </div>
        <DeadlineField v-model="deadline" />
        <button type="submit" class="pc-btn" :disabled="busy">模拟调整</button>
        </fieldset>
      </form>
      <button v-if="inserted" class="pc-link" :disabled="busy" @click="$emit('remove', task.id)">移除此插单</button>
      <a v-if="task.run_id && board.mode !== 'demo' && !inserted" class="pc-link" :href="'/?run_id=' + encodeURIComponent(task.run_id)">查看运行详情</a>
    </aside>`,
};
