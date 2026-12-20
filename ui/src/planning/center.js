import {
  Workflow, ChartGantt, Moon, Sun, RefreshCw, Plus, Sparkles, ArrowRight, TriangleAlert, FlaskConical, Box,
} from "lucide-vue-next";
import { initialPreview, previewComputed, previewMethods } from "./preview.js";
import { DAY, WEEK, confirmationDetails, duration, planStats, taskLabel, when } from "./model.js";
import Gantt from "./gantt.js";
import DecisionGuide from "./decision-guide.js";
import Comparison from "./comparison.js";
import TaskList from "./task-list.js";
import TaskEditor from "./task-editor.js";
import Insertion from "./insertion.js";
import Modal from "./modal.js";
import Resources from "./resources.js";
import Experiment from "./experiment.js";

const views = [
  ["plan", "智能排程", "ChartGantt"], ["resources", "设备资源", "Box"],
  ["alerts", "异常诊断", "TriangleAlert"], ["experiment", "实验决策", "FlaskConical"],
];
const modes = [["live", "实时队列"], ["demo", "示例数据"], ["replay", "历史回放"]];
const strategies = [
  ["balanced", "综合", "优先完成更多任务，兼顾交期、优先级与已等待时间"],
  ["deadline", "保交期", "优先让更多有截止要求的任务按时完成，再兼顾完成数量"],
  ["flow", "少等待", "优先完成更多任务，再减少后续排队总时长"],
];

export default {
  components: {
    Workflow, ChartGantt, Moon, Sun, RefreshCw, Plus, Sparkles, ArrowRight, TriangleAlert, FlaskConical, Box,
    Gantt, TaskEditor, Insertion, Modal, Resources, Experiment, DecisionGuide, TaskList, Comparison,
  },
  props: { theme: String },
  emits: ["toggle-theme"],
  provide() { return { planningTime: () => Date.now() + this.serverOffset }; },
  data() {
    return {
      views, modes, windows: [[DAY, "日"], [WEEK, "周"]],
      view: "plan", ...initialPreview(), probeTimer: null, strategies, list: false,
    };
  },
  computed: {
    ...previewComputed,
    onboarding() { return this.mode === "live" && this.display && !this.display.resources.length; },
    stats() { return this.display ? planStats(this.display.plan) : []; },
    locked() { return this.showingCurrent && this.previewing; },
    strategyHint() { return strategies.find(([key]) => key === this.strategy)?.[2]; },
    confirmations() {
      const before = new Map((this.board.current?.tasks || []).map(task => [task.id, task]));
      return new Map(this.board.tasks.map(task => [task.id, confirmationDetails(task, before.get(task.id), this.board.anchor)]));
    },
    setbacks() {
      return (this.display?.impact?.changes || []).filter(item => item.before != null &&
        (item.after == null || item.after > item.before));
    },
    solver() { return this.showingCurrent ? "按当前派发顺序估算" : this.board?.plan.solver === "cp-sat" ? "约束优化" : "启发式排程"; },
  },
  async mounted() {
    const query = new URLSearchParams(location.search);
    const mode = query.get("mode");
    if (views.some(([key]) => query.get("tab") === key)) this.view = query.get("tab");
    this.probeTimer = setInterval(this.checkRevision, 30_000);
    document.addEventListener("visibilitychange", this.checkRevision);
    await this.load(modes.some(([key]) => key === mode) ? mode : "live");
    const focus = query.get("focus_run");
    if (this.board?.mode === "live" && focus) this.focusRun(focus);
  },
  beforeUnmount() {
    clearInterval(this.probeTimer);
    document.removeEventListener("visibilitychange", this.checkRevision);
  },
  methods: {
    ...previewMethods, when, duration, taskLabel,
    openDevices(discover) {
      this.view = "resources";
      if (discover) this.$nextTick(() => this.$refs.resources?.discover());
    },
    focusRun(run) {
      const tasks = this.display.tasks.filter(task => task.run_id === run);
      const estimate = this.display.run_estimates?.find(item => item.run_id === run);
      if (tasks.length) {
        this.selected = tasks[0].id;
        this.notice = "已定位运行 " + run.slice(0, 8) + "，共 " + tasks.length + " 项任务等待设备。";
      } else {
        this.selected = "";
        this.notice = "运行 " + run.slice(0, 8) + " 暂无可调整的排队任务。";
        if (estimate) this.notice += estimate.end == null ? estimate.reason : "预计完成时间为 " + when(this.board.anchor, estimate.end) + "。";
      }
    },
    inspect(id) {
      this.selected = id;
      this.$nextTick(() => this.$refs.editor?.$el.scrollIntoView({ block: "nearest" }));
    },
    address(signal) {
      const { id, action } = signal;
      if (action === "deadline") return this.simulate({ strategy: "deadline", selected: id });
      this.selected = id;
      if (action === "resource") this.view = "resources";
      else if (action === "window") this.resizeWindow(WEEK);
      else if (action === "dependency") this.inspect(this.display.plan.blocked.find(row => row.id === id)?.blocked_by || id);
      else this.inspect(id);
    },
  },
  template: `
    <main class="ws-home pc" :data-theme="theme">
      <header class="ws-top"><div class="ws-top-inner">
        <a class="ws-brand" href="/" aria-label="Smart Scheduler 会话首页">
          <span class="ws-brand-icon"><Workflow :size="21" /></span>Smart Scheduler
        </a>
        <nav class="ws-nav" aria-label="工作台导航">
          <a class="ws-catalog" href="/">会话首页</a><a class="ws-catalog" href="/?view=workflows">流程目录</a>
          <a class="ws-catalog" href="/?view=dashboard">调度监控</a>
          <button @click="$emit('toggle-theme')" :aria-label="theme === 'dark' ? '切换浅色主题' : '切换深色主题'">
            <component :is="theme === 'dark' ? 'Sun' : 'Moon'" :size="18" /></button>
        </nav>
      </div></header>
      <div class="pc-content">
        <div class="pc-row pc-title">
          <h1>智能调度中心</h1>
          <div class="pc-tools">
            <div class="pc-choice" role="group" aria-label="数据来源">
              <button v-for="[key, label] in modes" :key="key" :aria-pressed="mode === key"
                :disabled="busy" @click="mode !== key && load(key)">{{ label }}</button>
            </div>
            <button class="pc-icon" aria-label="刷新数据" title="刷新并保留仍有效的调整" :disabled="busy" @click="refresh"><RefreshCw :size="17" /></button>
          </div>
        </div>
        <nav class="pc-tabs" aria-label="智能调度功能">
          <button v-for="[key, label, icon] in views" :key="key" :aria-current="view === key ? 'page' : null"
            @click="view = key" :disabled="busy"><component :is="icon" :size="17" />{{ label }}
            <b v-if="key === 'alerts' && board?.alerts.length">{{ board.alerts.length }}</b>
          </button>
        </nav>
        <p v-if="notice" class="pc-note" role="status">{{ notice }}</p>
        <p v-if="error && !modal" class="pc-error" role="alert">{{ error }}
          <button class="pc-link" :disabled="busy" @click="refresh">重新读取</button></p>
        <p v-if="busy" role="status" class="pc-note">正在处理…</p>
        <template v-if="board">
          <section v-if="view === 'plan'" class="pc-stack">
            <div v-if="stale" class="pc-warning pc-row" role="alert">
              <span>{{ stale }}当前显示上次读取的结果。</span>
              <button class="pc-btn" :disabled="busy" @click="refresh">{{ previewing || pending.length ? '保留调整并重新试排' : '刷新队列' }}</button>
            </div>
            <p v-else-if="probeError" class="pc-warning">暂时无法核实队列是否变化，请检查连接后刷新。</p>
            <div v-if="!onboarding" class="pc-row pc-toolbar">
              <div class="pc-tools">
                <div v-if="board.current" class="pc-choice" role="group" aria-label="排程视图">
                  <button :aria-pressed="showingCurrent" @click="showQueue(true)" :disabled="busy">当前队列</button>
                  <button :aria-pressed="!showingCurrent" @click="showQueue(false)" :disabled="busy">建议排程</button>
                </div>
                <div class="pc-choice" role="group" aria-label="排程窗口">
                  <button v-for="[minutes, label] in windows" :key="minutes" :aria-pressed="horizon === minutes"
                    @click="resizeWindow(minutes)" :disabled="busy">{{ label }}</button>
                </div>
                <b>{{ when(board.anchor) }} 起</b><small>北京时间 · {{ solver }}</small>
              </div>
              <div class="pc-tools">
                <label v-if="!showingCurrent" class="pc-check"><input type="checkbox" v-model="compare" />对比{{ display.baseLabel }}</label>
                <button class="pc-btn" :disabled="busy || !!stale || !display.resources.length || extra.length >= 30 || board.tasks.length >= 120" @click="error = ''; modal = 'insert'"><Plus :size="15" />模拟插队</button>
                <button v-if="history.length && !pending.length" class="pc-btn" :disabled="busy || !!stale" @click="undo">撤销</button>
                <button v-if="previewing" class="pc-btn" :disabled="busy" @click="load()">重置</button>
                <button v-if="mode === 'live' && locked" class="pc-btn primary" :disabled="busy" @click="showQueue(false)">返回预览</button>
                <button v-else-if="mode === 'live' && !applicable && !extra.length" class="pc-btn primary" :disabled="busy || !!stale || !board.tasks.length || board.truncated" @click="simulate()">生成预览</button>
                <button v-else-if="mode === 'live'" class="pc-btn primary" :disabled="busy || !applicable" @click="confirmed = false; modal = 'apply'">应用排程</button>
              </div>
            </div>
            <div v-if="pending.length" class="pc-note pc-tools" role="status">
              <b>{{ pending.length }} 项修改待试排</b>
              <span>图表仍显示上次结果，下次试排会合并这些修改。</span>
              <button class="pc-link" :disabled="busy" @click="clearInputs">还原输入</button>
            </div>
            <p v-if="mode === 'replay'" class="pc-warning">用历史记录重算两种排程，播放的是预计进度。不会修改原始记录。</p>
            <p v-else-if="board.truncated" class="pc-warning">当前队列超出单次排程上限，图中仅显示部分任务，无法应用。</p>
            <p v-else-if="extra.length" class="pc-warning">建议排程含 {{ extra.length }} 项模拟插单，仅供比较。移除插单后可重新生成实时排程。</p>
            <div v-if="board.tasks.length" class="pc-tools pc-strategies">
              <b>试排策略</b>
              <div class="pc-choice" role="group" aria-label="试排策略">
                <button v-for="[key, label, hint] in strategies" :key="key" :title="hint" :disabled="busy || !!stale"
                  :aria-pressed="!showingCurrent && strategy === key" @click="simulate({ strategy: key })">{{ label }}</button>
              </div>
              <button class="pc-btn" :disabled="busy || !!stale" @click="error = ''; modal = 'compare'">对比策略</button>
              <small>{{ showingCurrent ? '选择策略查看建议，确认应用后才会改变队列。' : strategyHint }}</small>
            </div>
            <DecisionGuide v-if="display.plan.analysis && display.tasks.length" :board="display" :horizon="horizon"
              :busy="busy || !!stale" :selected="selected" @action="address" @select="inspect" />
            <div v-if="display.impact && board.tasks.length" class="pc-impact">
              <b>{{ board.current ? '相比当前队列' : '相比调整前' }}</b>
              <span>提前 {{ board.impact.advanced }} 项，推迟 {{ board.impact.delayed }} 项，新移出窗口 {{ board.impact.newly_blocked }} 项</span>
              <b v-if="board.impact.newly_late" class="bad">新增超期 {{ board.impact.newly_late }} 项</b>
              <button v-for="item in setbacks" :key="item.id" class="pc-link" @click="selected = item.id">
                {{ tasks.has(item.id) ? taskLabel(tasks.get(item.id)) : item.id }} · {{ item.after == null ? '移出窗口' : '推迟 ' + duration(item.after - item.before) }}
              </button>
            </div>
            <div class="pc-sheet">
              <dl v-if="!onboarding" class="pc-metrics">
                <div v-for="stat in stats" :key="stat.key" :title="stat.hint">
                  <dt>{{ stat.label }}</dt>
                  <dd>{{ stat.value }}<small>{{ stat.unit }}</small></dd>
                  <small v-if="comparing" :class="stat.tone">{{ display.baseLabel }} {{ stat.base }} · {{ stat.delta }}</small>
                </div>
              </dl>
              <div class="pc-overview" :class="{ 'no-task': !task }">
                <div class="pc-plot">
                  <div class="pc-row" v-if="!onboarding">
                    <div class="pc-tools"><h2>{{ list ? '排程任务' : '设备甘特图' }}</h2>
                      <small>{{ display.plan.entries.length }} 项已排入 · {{ display.plan.blocked.length }} 项未排入</small>
                    </div>
                    <div class="pc-choice" v-if="display.tasks.length" role="group" aria-label="任务显示方式">
                      <button :aria-pressed="!list" @click="list = false">甘特图</button>
                      <button :aria-pressed="list" @click="list = true">任务清单</button>
                    </div>
                  </div>
                  <TaskList v-if="list && display.tasks.length" :board="display" :selected="selected" :locked="locked"
                    :busy="busy || !!stale" @select="inspect" @adjust="adjust" />
                  <Gantt v-else-if="display.resources.length" :board="display" :selected="selected" :horizon="horizon"
                    :compare="comparing" @select="inspect" />
                  <div v-else-if="onboarding" class="pc-empty pc-stack pc-start">
                    <ChartGantt :size="32" />
                    <h2>还没有托管设备</h2>
                    <p>{{ board.resources.length ? '已登记 ' + board.resources.length + ' 台设备。请核对设备状态和并发位后再启用托管。'
                      : '从已保存的流程提取设备信息，核对后启用托管。需要设备的就绪任务会在这里排队。' }}</p>
                    <div class="pc-tools">
                      <button class="pc-btn" :class="{ primary: !board.resources.length }" :disabled="busy" @click="openDevices(true)">从流程登记</button>
                      <button class="pc-btn" :class="{ primary: board.resources.length }" :disabled="busy" @click="openDevices(false)">配置设备</button>
                      <button class="pc-link" :disabled="busy" @click="load('demo')">体验示例 <ArrowRight :size="15" /></button>
                    </div>
                  </div>
                  <p v-else class="pc-empty">当前没有可显示的设备。</p>
                  <p v-if="mode === 'live' && display.resources.length && !display.tasks.length" class="pc-empty">暂时没有等待设备的任务。</p>
                  <div v-if="!list && display.plan.blocked.length && !display.plan.analysis" class="pc-blocked">
                    <button v-for="item in display.plan.blocked" :key="item.id" class="pc-warning" @click="inspect(item.id)">
                      <b>{{ tasks.has(item.id) ? taskLabel(tasks.get(item.id)) : item.id }}</b> · {{ item.reason }}</button>
                  </div>
                  <details v-if="display.run_estimates?.length" class="pc-estimates">
                    <summary>流程预计完成时间（{{ display.run_estimates.length }}）</summary>
                    <div v-for="estimate in display.run_estimates" :key="estimate.run_id" class="pc-row">
                      <div>{{ estimate.name }}
                        <a class="pc-link" :href="'/?run_id=' + encodeURIComponent(estimate.run_id)">{{ estimate.run_id.slice(0,8) }}</a>
                        <small>{{ estimate.reason }}</small>
                      </div>
                      <b>{{ estimate.end == null ? '暂无法估算' : when(board.anchor, estimate.end) }}</b>
                    </div>
                  </details>
                </div>
                <TaskEditor v-if="task" ref="editor" :key="version + '/' + selected + '/' + current" :task="task" :board="display"
                  :pending="locked ? null : pending.find(item => item.id === selected)" @edit="editTask"
                  :busy="busy || !!stale" :locked="locked" :inserted="inserted" @select="selected = $event" @adjust="adjust"
                  @remove="removeInsert" @resume="showQueue(false)" />
              </div>
            </div>
            <p v-if="promptHint" id="pc-prompt-tip" role="alert" class="pc-warning">{{ promptHint }} 已保留输入，请修改后再试。</p>
            <form v-if="board.tasks.length" class="pc-assistant" @submit.prevent="simulate({ prompt })">
              <label for="pc-prompt"><Sparkles :size="18" />排程助手</label>
              <input id="pc-prompt" v-model="prompt" required maxlength="1000" :disabled="busy"
                :aria-describedby="promptHint ? 'pc-prompt-tip' : null" @input="promptHint = ''"
                :placeholder="task ? '例如，优先安排' + taskLabel(task) : '输入任务名和调度要求'" />
              <button v-if="task && !prompt" type="button" class="pc-link" :disabled="busy"
                @click="prompt = '优先安排' + taskLabel(task)">填入当前任务</button>
              <label class="pc-check" title="启用后，将调度要求、任务名称和标识发送至配置的模型网关"><input type="checkbox" v-model="model" />使用模型</label>
              <button class="pc-btn primary" :disabled="busy || !!stale || !board.tasks.length || !prompt.trim()">预览建议 <ArrowRight :size="16" /></button>
            </form>
          </section>
          <Resources v-else-if="view === 'resources'" :key="mode" ref="resources" :board="board" @changed="changed" />
          <section v-else-if="view === 'alerts'" class="pc-sheet pc-section">
            <h2>异常诊断</h2>
            <p v-if="!board.alerts.length" class="pc-empty">当前窗口内未发现需处理的异常。</p>
            <article v-for="(alert, i) in board.alerts" :key="i" class="pc-row pc-alert">
              <div><small>{{ alert.category }}</small><h3>{{ alert.name }}</h3><p>{{ alert.action }}</p></div>
              <a v-if="alert.run_id && mode !== 'demo'" class="pc-link" :href="'/?run_id=' + encodeURIComponent(alert.run_id)">查看运行详情</a>
              <button v-else class="pc-btn" @click="view = 'resources'">查看设备</button>
            </article>
          </section>
          <Experiment v-else :mode="mode" />
        </template>
      </div>
      <Modal v-if="modal === 'choose'" heading="请选择同名任务" :busy="busy" @close="modal = error = ''">
        <div class="pc-stack">
          <p>只对所选运行生成建议。若要一起调整，请返回并写明“所有”。</p>
          <div v-for="item in choices" :key="item.id" class="pc-row pc-suggestion">
            <div><b>{{ taskLabel(item) }}</b><small>优先级 {{ item.priority }} · 耗时 {{ duration(item.duration) }} · 任务 {{ item.id }}</small></div>
            <button class="pc-btn" :disabled="busy" @click="simulate({ prompt, scopeId: item.id, selected: item.id })">只试排此项</button>
          </div>
          <p v-if="error" class="pc-error" role="alert">{{ error }}</p>
        </div>
      </Modal>
      <Comparison v-if="modal === 'compare'" :board="board" :horizon="horizon" :overrides="trialOverrides" :extra="extra"
        :strategies="strategies" :busy="busy" :error="error" @choose="simulate({ strategy: $event })"
        @close="modal = error = ''" @stale="invalidate('排程依据已变化。')" />
      <Insertion v-if="modal === 'insert'" :resources="display.resources" :busy="busy"
        :error="error" @insert="insert" @close="modal = error = ''" />
      <Modal v-if="modal === 'apply'" heading="确认应用实时排程" :busy="busy" @close="modal = ''">
        <div class="pc-stack">
          <p>将保存已托管待排任务的顺序、优先级和调整后的耗时及截止时间。设备按调度规则执行，不会创建或启动新实验。</p>
          <p v-if="board.expires_at">请在北京时间 {{ when(board.expires_at, 0, 'seconds') }} 前确认。队列或设备状态有变化时需重新试排。</p>
          <p v-if="board.impact?.delayed || board.impact?.newly_late" class="pc-warning">相对当前队列推迟 {{ board.impact.delayed }} 项，新增超期 {{ board.impact.newly_late || 0 }} 项。</p>
          <ul><li v-for="item in board.plan.entries" :key="item.id">
            {{ when(board.anchor, item.start) }}　{{ taskLabel(tasks.get(item.id)) }}
            <small>{{ confirmations.get(item.id) }}</small>
          </li></ul>
          <template v-if="board.plan.blocked.length">
            <p class="pc-warning">以下 {{ board.plan.blocked.length }} 项未排入窗口。调整仍会保存，任务留在队列中按优先级等待。</p>
            <ul><li v-for="item in board.plan.blocked" :key="item.id">
              {{ taskLabel(tasks.get(item.id)) }}
              <small>{{ confirmations.get(item.id) }}</small>
            </li></ul>
          </template>
          <label class="pc-check"><input type="checkbox" v-model="confirmed" />已核对实时队列和任务顺序</label>
          <button class="pc-btn primary" :disabled="busy || !confirmed || !applicable" @click="apply">确认应用</button>
        </div>
      </Modal>
    </main>`,
};
