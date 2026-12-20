import { planningApi, errorText } from "./api.js";
import { duration, taskLabel, when } from "./model.js";
import Modal from "./modal.js";

export default {
  components: { Modal },
  props: { board: Object, horizon: Number, overrides: Array, extra: Array, strategies: Array, busy: Boolean, error: String },
  emits: ["close", "choose", "stale"],
  data() { return { report: null, loading: false, failure: "" }; },
  computed: {
    names() { return new Map(this.strategies.map(([key, label]) => [key, label])); },
    tasks() { return new Map(this.board.tasks.map(task => [task.id, task])); },
    columns() {
      return [
        { ...this.report.reference, title: this.board.mode === "live" ? "当前" : "调整前", strategy: "base", impact: null },
        ...this.report.options.map(row => ({ ...row, title: this.names.get(row.strategy) })),
      ];
    },
    metrics() {
      return [
        ["完成总数", item => item.completed],
        ["按时完成", item => item.due ? item.timely + "/" + item.due : "—"],
        ["平均等待（分）", item => item.mean_wait],
        ["波动风险", item => item.fragile],
        ["推迟", item => item.impact?.delayed],
        ["移出窗口", item => item.impact?.newly_blocked],
        ["新增超期", item => item.impact?.newly_late],
      ];
    },
  },
  mounted() { this.compare(); },
  methods: {
    when, duration,
    async compare() {
      this.loading = true;
      this.failure = "";
      try {
        const { revision, mode } = this.board;
        this.report = await planningApi.compare({ revision, mode, horizon: this.horizon, extra: this.extra, overrides: this.overrides });
      } catch (error) {
        if (error.status === 409) this.$emit("stale");
        else this.failure = errorText(error);
      } finally { this.loading = false; }
    },
    effects(option) {
      return option.impact.changes.map(change => {
        const task = this.tasks.get(change.id);
        const label = task ? taskLabel(task) : change.id;
        if (change.before == null) return label + " · 新排入";
        if (change.after == null) return label + " · 移出窗口";
        const diff = change.after - change.before;
        return label + (diff > 0 ? " · 推迟 " : " · 提前 ") + duration(Math.abs(diff));
      });
    },
  },
  template: `
    <Modal class="pc-comparison" heading="对比策略" :busy="busy" @close="$emit('close')">
      <p v-if="loading" role="status">正在用同一份队列分别计算三种策略…</p>
      <p v-else-if="failure" class="pc-error" role="alert">{{ failure }} <button class="pc-link" @click="compare">重试</button></p>
      <section v-else-if="report" class="pc-stack">
        <p>从 {{ when(report.anchor) }} 起，窗口内有 {{ report.due }} 项到期。
          <template v-if="overrides.length || extra.length">本次对比包含 {{ overrides.length }} 项任务调整和 {{ extra.length }} 项模拟插单。</template>
          <template v-else>三种策略使用相同的任务和设备状态。</template>
        </p>
        <div class="pc-note">
          <b v-if="report.recommendation.strategy">推荐{{ names.get(report.recommendation.strategy) }} · </b>{{ report.recommendation.reason }}
        </div>
        <div class="pc-scroll">
          <table>
            <thead><tr><th scope="col">指标</th>
              <th v-for="item in columns" :key="item.strategy" scope="col" :class="{ active: item.strategy === report.recommendation.strategy }">{{ item.title }}</th>
            </tr></thead>
            <tbody><tr v-for="[label, get] in metrics" :key="label">
              <th scope="row">{{ label }}</th>
              <td v-for="item in columns" :key="item.strategy" :class="{ active: item.strategy === report.recommendation.strategy,
                bad: label === '新增超期' && get(item) }">{{ get(item) ?? '—' }}</td>
            </tr></tbody>
          </table>
        </div>
        <small>平均等待按排入的任务计算。推迟和移出窗口相对{{ board.mode === 'live' ? '当前队列' : '调整前排程' }}，按开始时间比较。</small>
        <article v-for="item in report.options" :key="item.strategy" class="pc-row">
          <div>
            <b>{{ names.get(item.strategy) }}</b>
            <details v-if="item.impact.changes.length"><summary>查看影响（{{ item.impact.changes.length }}）</summary>
              <p v-for="(change, index) in effects(item)" :key="index">{{ change }}</p>
            </details>
            <small v-else>任务开始时间不变</small>
          </div>
          <button class="pc-btn" :class="{ primary: item.strategy === report.recommendation.strategy }"
            :disabled="busy" @click="$emit('choose', item.strategy)">预览{{ names.get(item.strategy) }}</button>
        </article>
        <p v-if="error" class="pc-error" role="alert">{{ error }}</p>
        <small>选择策略会重新试排，结果可能随时间变化。对比不会改动实时队列。</small>
      </section>
    </Modal>`,
};
