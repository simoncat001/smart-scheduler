import { ArrowUpRight, ChartGantt, Crosshair, X } from "lucide-vue-next";
import { planningApi, errorText } from "./api.js";
import { duration, taskLabel, when } from "./model.js";
import "./preflight.css";

const startOffsets = [0, 30, 60, 120, 240, 480, 1440];

export default {
  name: "WorkflowPreflight",
  components: { ArrowUpRight, ChartGantt, Crosshair, X },
  props: { snapshot: { type: Object, required: true } },
  emits: ["close", "select"],
  data() { return { report: null, busy: false, error: "", delay: 0 }; },
  computed: {
    offsets() {
      return startOffsets.includes(this.delay) ? startOffsets : [...startOffsets, this.delay].sort((a, b) => a - b);
    },
    suggestion() { return this.report?.suggestion; },
    span() { return Math.max(1, ...this.report.nodes.map(n => (n.end ?? 0) - this.report.delay_minutes)); },
    uncertain() { return this.report.nodes.find(n => n.reason); },
    fallback() { return this.report.nodes.filter(n => n.source === "timeout").length; },
  },
  mounted() {
    this.$refs.dialog.showModal();
    this.run();
  },
  beforeUnmount() { this.$refs.dialog.close(); },
  methods: {
    duration, taskLabel,
    time(offset) { return offset == null ? "待定" : when(this.report.anchor, offset); },
    geometry(node) {
      return { left: (node.start - this.report.delay_minutes) / this.span * 100 + "%",
        width: node.duration / this.span * 100 + "%" };
    },
    async run(delay = this.delay) {
      if (this.busy || !Number.isInteger(delay) || delay < 0 || delay > 10080) return;
      this.delay = delay;
      this.busy = true;
      this.error = "";
      try {
        this.report = await planningApi.preflight({ ...this.snapshot, delay_minutes: delay });
      } catch (error) {
        this.report = null;
        this.error = errorText(error);
      } finally { this.busy = false; }
    },
  },
  template: `
    <dialog ref="dialog" class="wf-preflight" aria-label="排程预演" @cancel.prevent="$emit('close')">
      <header><h2><ChartGantt :size="20" />排程预演</h2>
        <button class="wf-icon-button" aria-label="关闭" @click="$emit('close')"><X :size="18" /></button>
      </header>
      <p>按当前画布和实时队列估算，不保存草稿、不预约设备、不启动实验。时间为北京时间。</p>
      <form @submit.prevent="run()">
        <label>假设启动时间<select v-model.number="delay" :disabled="busy" @change="run()">
          <option v-for="n in offsets" :value="n" :key="n">{{ n ? duration(n) + '后' : '现在' }}</option>
        </select></label>
        <button class="wf-command" :disabled="busy">重新预演</button>
      </form>
      <p v-if="error" role="alert" class="pf-risk">{{ error }}</p>
      <p v-if="busy" role="status">正在检查设备与队列…</p>
      <template v-else-if="report">
        <dl aria-live="polite">
          <div><dt>预计完成</dt><dd>{{ time(report.end) }}</dd></div>
          <div><dt>各节点合计等待</dt><dd>{{ duration(report.waiting) }}</dd></div>
          <div><dt>已有任务推迟</dt><dd :class="{ 'pf-risk': report.impact.length }">{{ report.impact.length }} 项</dd></div>
        </dl>
        <div v-if="uncertain" class="pf-advice pf-risk">
          <span>{{ uncertain.name }} · {{ uncertain.reason }}。后续时间待定。</span>
          <button class="wf-command" @click="$emit('select', uncertain.id)">查看节点</button>
        </div>
        <div v-else-if="suggestion" class="pf-advice">
          <span>建议 {{ time(suggestion.delay_minutes) }} 启动，预计 {{ time(suggestion.end) }} 完成。合计等待 {{ duration(suggestion.waiting) }}，不推迟已有任务。</span>
          <button class="wf-command wf-primary" @click="run(suggestion.delay_minutes)">按建议时间预演</button>
        </div>
        <details v-if="report.impact.length" open>
          <summary>可能受影响的已有任务</summary>
          <p v-for="item in report.impact" :key="item.id">{{ taskLabel(item) }} · {{ time(item.before) }} → {{ time(item.after) }}
            <b class="pf-risk">推迟 {{ duration(item.delay) }}{{ item.newly_late ? '，将超期' : '' }}</b></p>
        </details>
        <section aria-label="节点时间线">
          <div class="pf-caption"><b>节点时间线</b><span>{{ time(report.delay_minutes) }} 起 · 已托管 {{ report.managed }} 个设备节点</span></div>
          <button v-for="node in report.nodes" :key="node.id" class="pf-node" :aria-label="'定位 ' + node.name" @click="$emit('select', node.id)">
            <span><b>{{ node.name }}</b><small>{{ node.resource_name || (node.kind === 'device' ? '未托管' : node.kind === 'compute' ? '计算节点' : '流程控制') }}</small></span>
            <span class="pf-track"><i v-if="node.duration && node.start != null" :style="geometry(node)"></i></span>
            <span v-if="node.reason" class="pf-risk">{{ node.reason }}</span>
            <span v-else>{{ time(node.start) }}{{ node.duration ? ' · ' + duration(node.duration) : '' }}
              <small><b v-if="node.wait" class="pf-risk">等待 {{ duration(node.wait) }} · </b>{{ node.source === 'history' ? node.samples + ' 条历史记录' : node.source === 'timeout' ? '执行超时值' : '不计耗时' }}</small>
            </span>
            <Crosshair :size="15" />
          </button>
        </section>
        <p v-if="report.unmanaged" class="pf-risk">{{ report.unmanaged }} 个设备节点未托管，未计入它们的设备冲突。
          <a href="/?view=planning&mode=live&tab=resources" target="_blank" rel="noopener">登记设备 <ArrowUpRight :size="14" /></a>
        </p>
        <p>只考虑正在占用设备和已就绪的任务，后续入队、失败重试和人工处理可能影响结果。{{ fallback ? fallback + ' 个节点历史样本不足，按执行超时值估算。' : '' }}</p>
      </template>
    </dialog>`,
};
