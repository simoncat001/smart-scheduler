import { deadlineChange, deadlineLabel, duration, taskLabel, when } from "./model.js";
import DeadlineField from "./deadline-field.js";

export default {
  components: { DeadlineField },
  props: { board: Object, selected: String, busy: Boolean, locked: Boolean },
  emits: ["select", "adjust"],
  data() {
    return { query: "", scope: "all", selectedIds: [], priority: "", deadline: "", clear: false };
  },
  computed: {
    rows() {
      const details = new Map(this.board.plan.entries.map(e => [e.id, e]));
      const problems = new Map((this.board.plan.analysis?.signals || []).map(row => [row.id, row]));
      const resources = new Map(this.board.resources.map(r => [r.id, r.name]));
      return this.board.tasks.map(task => {
        const entry = details.get(task.id);
        const machine = entry ? resources.get(entry.resource_id) : task.resource_ids.map(id => resources.get(id)).join("、");
        return { task, entry, machine, issue: problems.get(task.id), label: taskLabel(task) };
      }).sort((a, b) => (a.entry?.start ?? Infinity) - (b.entry?.start ?? Infinity));
    },
    filtered() {
      const query = this.query.toLowerCase().trim();
      return this.rows.filter(({ task, label, machine, issue, entry }) =>
        (this.scope === "all" || (this.scope === "risk" ? issue : !entry)) &&
        [label, machine, task.id, task.run_id].some(text => text?.toLowerCase().includes(query)));
    },
    all() { return Boolean(this.filtered.length && this.filtered.every(row => this.selectedIds.includes(row.task.id))); },
    valid() { return this.selectedIds.length && (this.priority !== "" || this.deadline || this.clear); },
  },
  watch: {
    board() { this.selectedIds = []; },
    query() { this.selectedIds = []; },
    scope() { this.selectedIds = []; },
  },
  methods: {
    duration, when, deadlineLabel,
    selectAll() { this.selectedIds = this.all ? [] : this.filtered.map(row => row.task.id); },
    submit() {
      if (this.locked || this.busy || !this.valid) return;
      this.$emit("adjust", this.selectedIds.map(id => ({
        id, ...(this.priority !== "" && { priority: this.priority }),
        ...(this.clear ? { deadline: null } : this.deadline && deadlineChange(this.deadline)),
      })));
    },
  },
  template: `
    <div class="pc-list pc-stack">
      <div class="pc-tools">
        <input type="search" aria-label="搜索任务" placeholder="任务名、运行编号或设备" v-model="query" />
        <select aria-label="筛选任务" v-model="scope"><option value="all">全部任务</option>
          <option value="risk">需关注</option><option value="blocked">未排入</option></select>
        <span>{{ filtered.length }} 项</span>
      </div>
      <form v-if="selectedIds.length && !locked" @submit.prevent="submit">
        <fieldset class="pc-batch" :disabled="busy">
        <label>批量优先级<input type="number" min="1" max="10" v-model.number="priority" placeholder="不变" /></label>
        <DeadlineField v-if="!clear" v-model="deadline" label="共同截止时间（北京时间）" />
        <label class="pc-check"><input type="checkbox" v-model="clear" />清除交期</label>
        <button class="pc-btn" :disabled="busy || !valid" aria-label="批量试排">批量试排（{{ selectedIds.length }}）</button>
        </fieldset>
      </form>
      <div class="pc-scroll">
        <table>
          <thead><tr>
            <th v-if="!locked"><input type="checkbox" aria-label="选择筛选结果" :checked="all" :disabled="!filtered.length" @change="selectAll" /></th>
            <th>任务 / 设备</th><th>优先级</th><th>预计完成</th><th>截止时间</th><th>状态</th>
          </tr></thead>
          <tbody><tr v-for="row in filtered" :key="row.task.id" :class="{ active: row.task.id === selected }">
            <td v-if="!locked"><input type="checkbox" :aria-label="'选择 ' + row.label" :value="row.task.id" v-model="selectedIds" /></td>
            <td><button class="pc-link" @click="$emit('select', row.task.id)">{{ row.label }}</button><small>{{ row.machine }}</small></td>
            <td>{{ row.task.priority }}</td>
            <td>{{ row.entry ? when(board.anchor, row.entry.end) : '—' }}</td>
            <td>{{ deadlineLabel(row.task, board.anchor) }}</td>
            <td :class="{ bad: !!row.issue }">{{ !row.entry ? '未排入' : row.issue?.kind === 'late' ? '超期 ' + duration(row.issue.minutes)
              : row.issue ? '耗时波动' : row.task.deadline == null ? '已排入' : '准时' }}</td>
          </tr></tbody>
        </table>
        <p v-if="!filtered.length" class="pc-empty">没有匹配的任务。</p>
      </div>
    </div>`,
};
