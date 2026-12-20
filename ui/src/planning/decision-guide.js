import { CircleCheck, TriangleAlert } from "lucide-vue-next";
import { duration, taskLabel, WEEK } from "./model.js";

export default {
  components: { CircleCheck, TriangleAlert },
  props: { board: Object, horizon: Number, busy: Boolean, selected: String },
  emits: ["select", "action"],
  data() { return { expanded: false }; },
  computed: {
    report() { return this.board.plan.analysis; },
    devices() { return new Map(this.board.resources.map(r => [r.id, r.name])); },
    tasks() { return new Map(this.board.tasks.map(t => [t.id, t])); },
    load() { return this.report.bottleneck; },
    warnings() {
      return this.report.signals.map(item => {
        let action = item.action;
        if ((action === "window" && this.horizon === WEEK) ||
            (action === "deadline" && this.board.plan.strategy === "deadline") ||
            (action === "resource" && this.board.mode !== "live")) action = "review";
        return { ...item, action, label: taskLabel(this.tasks.get(item.id)), button: {
          deadline: "试排保交期", review: "查看任务", resource: "检查设备", dependency: "查看前置任务", window: "查看整周",
        }[action] };
      });
    },
    visible() {
      return this.expanded ? this.warnings : [this.warnings.find(w => w.id === this.selected) || this.warnings[0]];
    },
  },
  methods: { duration },
  template: `
    <section class="pc-guide" :class="{ 'has-risk': warnings.length }" aria-label="排程诊断">
      <div class="pc-row">
        <div class="pc-tools">
          <template v-if="warnings.length">
            <b><TriangleAlert :size="16" />{{ warnings.length }} 项需关注</b>
            <span v-if="report.late">超期 {{ report.late }}</span>
            <span v-if="report.blocked">未排入 {{ report.blocked }}</span>
            <span v-if="report.fragile">耗时波动风险 {{ report.fragile }}</span>
          </template>
          <b v-else><CircleCheck :size="16" />{{ report.due ? '暂无交期风险' : '所有任务均已排入' }}</b>
          <button v-if="warnings.length > 1" class="pc-link" :aria-expanded="expanded" @click="expanded = !expanded">
            {{ expanded ? '收起' : '查看全部' }}</button>
        </div>
        <div class="pc-tools pc-guide-info">
          <span v-if="report.mean_wait != null">平均等待 {{ duration(report.mean_wait) }}</span>
          <span v-if="load">负载最高 · {{ devices.get(load.resource_id) }} {{ load.utilization }}%</span>
        </div>
      </div>
      <div v-if="warnings.length" class="pc-signals">
        <div v-for="row in visible" :key="row.id" class="pc-row">
          <span><button class="pc-link" @click="$emit('select', row.id)">{{ row.label }}</button>
            <template v-if="row.minutes"> · {{ row.kind === 'late' ? '预计超期' : '较慢时可能超期' }} {{ duration(row.minutes) }}</template>
            · {{ row.reason }}</span>
          <button class="pc-btn" :disabled="busy" @click="$emit('action', row)">{{ row.button }}</button>
        </div>
      </div>
    </section>`,
};
