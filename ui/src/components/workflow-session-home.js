import { ArrowRight, ArrowUpRight, ChartGantt, CornerDownLeft, FolderOpen, GitBranch, Layers3, Moon, Settings2, Sun, Workflow } from "lucide-vue-next";
import { workflowApi } from "../workflow-api.js";
import { normalizeWorkflowGraph } from "../workflow-graph.js";

export function workspaceUrl(id) {
  return "/?view=workflow-builder&workflow_id=" + encodeURIComponent(id) + "&assistant=1";
}

export function createSessionDraft(prompt = "") {
  const title = [...prompt.trim().replace(/\s+/g, " ")].slice(0, 40).join("");
  return workflowApi.create(title || "未命名实验流程", normalizeWorkflowGraph({ messaging_version: 2 }));
}

const editDate = new Intl.DateTimeFormat("zh-CN", { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hour12: false });

export default {
  components: { ArrowRight, ArrowUpRight, ChartGantt, CornerDownLeft, FolderOpen, GitBranch, Layers3, Moon, Settings2, Sun, Workflow },
  props: { theme: String },
  emits: ["toggle-theme"],
  data() {
    return { rows: [], loading: true, loadError: "", prompt: "", starting: false, startError: "", createdId: "" };
  },
  mounted() { this.loadRecent(); },
  methods: {
    workspaceUrl,
    editedAt(value) {
      const date = new Date(value);
      return value && Number.isFinite(date.getTime()) ? editDate.format(date) : "";
    },
    async loadRecent() {
      this.loading = true;
      this.loadError = "";
      try {
        this.rows = await workflowApi.catalog(6, 0);
      } catch (error) {
        this.loadError = error.message;
      } finally {
        this.loading = false;
      }
    },
    async startSession() {
      if (this.starting) return;
      this.starting = true;
      this.startError = "";
      try {
        const prompt = this.prompt.trim();
        if (!this.createdId) this.createdId = (await createSessionDraft(prompt)).id;
        if (prompt) window.sessionStorage.setItem("draft-session-prompt:" + this.createdId, prompt);
        window.location.assign(workspaceUrl(this.createdId));
      } catch (error) {
        this.startError = this.createdId ? "草稿已创建，浏览器无法暂存输入。可复制需求后打开草稿。" : "创建草稿失败：" + error.message;
        this.starting = false;
      }
    },
    onPromptKey(event) {
      if (event.key === "Enter" && !event.isComposing && (event.metaKey || event.ctrlKey)) {
        event.preventDefault();
        this.startSession();
      }
    },
  },
  template: `
    <main class="ws-home" :data-theme="theme">
      <header class="ws-top"><div class="ws-top-inner">
        <a class="ws-brand" href="/" aria-label="Smart Scheduler 会话首页"><span class="ws-brand-icon"><Workflow :size="21" aria-hidden="true" /></span>Smart Scheduler</a>
        <nav class="ws-nav" aria-label="工作台导航">
          <a href="/?view=planning" class="ws-catalog" aria-label="智能调度中心"><ChartGantt :size="17" aria-hidden="true" /><span>智能调度</span></a>
          <a href="/?view=workflows" class="ws-catalog" aria-label="流程目录"><FolderOpen :size="17" aria-hidden="true" /><span>流程目录</span></a>
          <a href="/?view=assistant-settings" title="助手配置" aria-label="助手配置"><Settings2 :size="18" aria-hidden="true" /></a>
          <button type="button" @click="$emit('toggle-theme')" :aria-label="theme==='dark'?'切换浅色主题':'切换深色主题'" :title="theme==='dark'?'切换浅色主题':'切换深色主题'"><component :is="theme==='dark'?'Sun':'Moon'" :size="18" aria-hidden="true"/></button>
        </nav>
      </div></header>

      <div class="ws-content">
        <section class="ws-hero" aria-labelledby="ws-start-title">
          <div class="ws-hero-head">
            <div><h1 id="ws-start-title">编排实验流程</h1><p>从一段实验需求开始，在对话与画布中完善步骤和参数。</p></div>
            <div class="ws-blueprint" aria-hidden="true"><span></span><i></i><b></b></div>
          </div>
          <form class="ws-composer" @submit.prevent="startSession">
            <label for="ws-prompt">实验需求</label>
            <textarea id="ws-prompt" v-model="prompt" rows="2" maxlength="4000" :disabled="starting"
              placeholder="例如，先采集薄膜样品的椭偏数据，再解析厚度并确认结果。" @keydown="onPromptKey"></textarea>
            <div class="ws-composer-foot"><small><CornerDownLeft :size="13" aria-hidden="true"/>Ctrl / ⌘ + Enter</small>
              <button class="ws-start" type="submit" :disabled="starting">{{ starting ? '正在创建…' : '新建会话' }}<ArrowRight :size="17" aria-hidden="true"/></button>
            </div>
          </form>
          <p v-if="startError" class="ws-error" role="alert">{{startError}} <a v-if="createdId" :href="workspaceUrl(createdId)">打开草稿</a></p>
        </section>
        <section class="ws-recent" aria-labelledby="ws-recent-title">
          <div class="ws-section-head"><h2 id="ws-recent-title">最近编辑</h2><a href="/?view=workflows">查看全部流程 <ArrowRight :size="15" aria-hidden="true"/></a></div>
          <p v-if="loading" class="ws-empty" role="status">正在读取最近流程…</p>
          <p v-else-if="loadError" class="ws-empty ws-error" role="alert">读取最近流程失败：{{loadError}} <button type="button" @click="loadRecent">重试</button></p>
          <div v-else-if="!rows.length" class="ws-empty"><Layers3 :size="21" aria-hidden="true"/><span>还没有编辑过的流程。创建会话后，可以在这里继续。</span></div>
          <ul v-else class="ws-cards"><li v-for="row in rows" :key="row.id">
            <a class="ws-card" :href="workspaceUrl(row.id)">
              <span class="ws-card-top"><span class="ws-card-icon"><GitBranch :size="18" aria-hidden="true"/></span><ArrowUpRight class="ws-card-arrow" :size="15" aria-hidden="true"/></span>
              <strong>{{row.name}}</strong>
              <span class="ws-card-meta"><span>{{row.node_count}} 个节点</span><time v-if="editedAt(row.updated_at)" :datetime="row.updated_at">{{editedAt(row.updated_at)}}</time></span>
            </a>
          </li></ul>
        </section>
      </div>
    </main>`,
};
