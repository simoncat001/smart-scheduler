import {
  Activity, ArrowLeft, ArrowUpRight, BookMarked, Bot, CircleAlert, GitBranch,
  MessageSquare, MessagesSquare, PanelLeft, Plus, Settings2, Trash2, UserRound, Wrench, X,
} from "lucide-vue-next";
import { workflowApi } from "../workflow-api.js";
import AssistantMemoryRecord from "./assistant-memory-record.js";

const suggestions = {
  firstDraft: [
    { title: "采集与解析", subtitle: "先搭建一条数据处理流程", prompt: "创建一份流程，先采集实验数据，再解析采集结果。" },
    { title: "并行表征", subtitle: "等待两路结果后汇合", prompt: "生成一份流程，让 XRD 和 EDS 并行表征，等待两路结果都完成后汇合数据。" },
  ],
  edit: [
    { title: "增加审批", subtitle: "在关键步骤前确认", prompt: "在当前草稿的最后一步之前加入人工审批，保留其他节点和连接。" },
    { title: "调整节点参数", subtitle: "修改当前流程的执行配置", prompt: "把当前草稿中第一个仪器节点的执行超时调整为两小时，保留其他配置。" },
  ],
  draft: [
    { title: "并行表征", subtitle: "XRD 和 EDS 同时运行", prompt: "从材料模板建一个流程，让 XRD 和 EDS 并行表征，等待结果都有效后汇合。" },
    { title: "加入人工审批", subtitle: "汇合后审核表征结果", prompt: "从材料模板创建一个流程，在表征结果汇合后加入人工审批。" },
  ],
  diagnosis: [
    { title: "查看等待原因", subtitle: "找到当前阻塞的节点", prompt: "这轮运行在等什么？请指出卡住的节点和对应记录。" },
    { title: "检查数据包", subtitle: "核对校验结果", prompt: "本轮有哪些数据包没有通过校验？我应该先检查哪个环节？" },
  ],
};

export default {
  name: "AssistantConversation",
  components: {
    AssistantMemoryRecord, Activity, ArrowLeft, ArrowUpRight, BookMarked, Bot, CircleAlert, GitBranch,
    MessageSquare, MessagesSquare, PanelLeft, Plus, Settings2, Trash2, UserRound, Wrench, X,
  },
  props: {
    scope: { type: String, required: true },
    title: { type: String, required: true },
    pendingText: { type: String, default: "" },
    emptyCanvas: Boolean,
    disabled: Boolean,
  },
  emits: ["selected", "busy", "suggest"],
  data() {
    return {
      sessions: [], activeId: "", turns: [], memories: [], note: "", titles: {},
      busy: false, error: "", active: true, epoch: 0, railOpen: false, view: "chat", announcement: "",
    };
  },
  computed: {
    isDraftEdit() { return this.scope.startsWith("draft:"); },
    isDraft() { return this.isDraftEdit || this.scope === "draft"; },
    examples() {
      if (this.isDraftEdit) return this.emptyCanvas ? suggestions.firstDraft : suggestions.edit;
      return this.isDraft ? suggestions.draft : suggestions.diagnosis;
    },
    introduction() {
      if (this.isDraftEdit && this.emptyCanvas) {
        return {title:"想创建怎样的流程？", text:"描述实验目标、步骤和先后关系，预览第一版流程。"};
      }
      if (this.isDraftEdit) return {title:"想怎样修改这个草稿？", text:"描述要修改的步骤或参数，在画布上预览后选择是否应用。"};
      if (this.isDraft) return {title:"想编排怎样的流程？", text:"描述实验步骤和先后关系，生成一份可编辑的流程草稿。"};
      return {title:"这轮运行需要查什么？", text:"根据本轮的节点状态、执行尝试和数据包，查找需要关注的环节。"};
    },
    scopeLabel() {
      if (this.isDraftEdit && !this.activeId && !this.busy && !this.error) return "新会话";
      return this.isDraft ? "" : "运行实例 · " + this.scope.slice("execution:".length).slice(-8);
    },
    titleId() { return this.isDraftEdit ? "draft-edit-session-title" : this.isDraft ? "draft-assistant-title" : "execution-diagnosis-title"; },
  },
  mounted() {
    window.addEventListener("resize", this.dockRail);
    this.refresh();
  },
  beforeUnmount() {
    this.active = false;
    this.epoch++;
    window.removeEventListener("resize", this.dockRail);
  },
  watch: {
    scope() {
      this.epoch++;
      this.sessions = []; this.memories = []; this.error = ""; this.busy = false;
      this.titles = {}; this.railOpen = false;
      this.select("", []); this.$emit("busy", false);
      this.refresh();
    },
    pendingText(question) {
      if (question) {
        this.announcement = "";
        this.scrollToReply(true);
      }
    },
  },
  methods: {
    async action(callback) {
      if (this.disabled || this.busy) return;
      const epoch = this.epoch, scope = this.scope;
      const current = () => this.active && this.epoch === epoch && this.scope === scope;
      this.error = ""; this.busy = true; this.$emit("busy", true);
      try { await callback(current); }
      catch (error) { if (current()) this.error = error.message; }
      finally {
        if (current()) { this.busy = false; this.$emit("busy", false); }
      }
    },
    refresh() {
      return this.action(async current => {
        // The session list can establish the owner cookie required by the memory endpoint.
        const sessions = await workflowApi.assistantSessions(this.scope);
        if (!current()) return;
        this.sessions = sessions.sessions;
        if (this.isDraftEdit) {
          let preferred = null;
          try { preferred = sessionStorage.getItem("draft-session-choice:" + this.scope); } catch {}
          // An empty string is the user's explicit new conversation. Null means no choice yet.
          const id = preferred === "" ? "" : (this.sessions.find(s => s.session_id === preferred) || this.sessions[0])?.session_id;
          await this.openSession(id, current);
          if (current() && preferred && !id) this.rememberDraftSession(null);
          return;
        }
        await this.refreshMemories();
      });
    },
    async refreshMemories() {
      const scope = this.scope, epoch = this.epoch;
      const result = await workflowApi.assistantMemories(scope, true);
      if (this.active && this.scope === scope && this.epoch === epoch) this.memories = result.memories;
    },
    updateMemory(memory) {
      this.memories = [memory, ...this.memories.filter(item => item.id !== memory.id)];
    },
    select(id, turns) {
      this.activeId = id;
      this.turns = turns;
      if (turns[0]?.question) this.titles[id] = turns[0].question;
      this.note = "";
      this.view = "chat";
      this.announcement = "";
      this.$emit("selected", id, turns);
    },
    rememberDraftSession(id) {
      if (!this.isDraftEdit) return;
      try {
        const key = "draft-session-choice:" + this.scope;
        if (id === null) sessionStorage.removeItem(key);
        else sessionStorage.setItem(key, id);
      } catch { /* The current selection remains usable without tab storage. */ }
    },
    async openSession(id, current) {
      if (!id) { this.select("", []); return; }
      const history = await workflowApi.assistantSession(this.scope, id);
      if (!current()) return;
      this.select(id, history.turns);
      this.rememberDraftSession(id);
      this.scrollToReply(true);
    },
    switchTo(id) {
      return this.action(async current => {
        if (id && id !== this.activeId) {
          await this.openSession(id, current);
          if (!current()) return;
        } else if (!id) {
          this.select("", []);
          this.rememberDraftSession("");
        } else {
          this.view = "chat";
        }
        this.closeRail();
      });
    },
    scrollToReply(force = false) {
      const log = this.$refs.transcript;
      if (!log || this.view !== "chat") return;
      if (!force && log.scrollHeight - log.scrollTop - log.clientHeight > 64) return;
      this.$nextTick(() => {
        if (this.$refs.transcript !== log || this.view !== "chat") return;
        const reply = log.querySelector(".chat-turn:last-child .is-assistant");
        if (!reply) return;
        // A long answer opens at its first line, without scrolling the outer execution page.
        const fromTop = reply.getBoundingClientRect().top - log.getBoundingClientRect().top + log.scrollTop;
        log.scrollTop = Math.min(log.scrollHeight - log.clientHeight, Math.max(0, fromTop - 16));
      });
    },
    record(id, question, answer, receipts) {
      if (!id) return;
      const turns = this.activeId === id ? this.turns : [];
      this.activeId = id;
      this.rememberDraftSession(id);
      this.turns = [...turns, {question, answer, tool_receipts: receipts || []}];
      this.titles[id] ||= this.turns[0].question;
      this.sessions = [{session_id:id, turn_count:this.turns.length, updated_at:new Date().toISOString()}, ...this.sessions.filter(item => item.session_id !== id)];
      this.announcement = "助手已回复，第 " + this.turns.length + " 轮对话。";
      this.scrollToReply();
    },
    removeSession() {
      if (!this.activeId || !window.confirm("删除本次会话、问答历史及本会话保存的备注？")) return;
      return this.action(async current => {
        const id = this.activeId;
        await workflowApi.deleteAssistantSession(this.scope, id);
        if (!current()) return;
        this.sessions = this.sessions.filter(item => item.session_id !== id);
        delete this.titles[id];
        this.select("", []);
        this.closeRail();
        if (this.isDraftEdit) {
          this.rememberDraftSession(null);
          if (this.sessions.length) await this.openSession(this.sessions[0].session_id, current);
        } else await this.refreshMemories();
      });
    },
    saveNote() {
      const text = this.note.trim();
      if (!this.activeId || !text) return;
      return this.action(async current => {
        const memory = await workflowApi.remember(this.scope, this.activeId, text);
        if (!current()) return;
        this.updateMemory(memory);
        this.note = "";
      });
    },
    sessionDate(item) {
      const date = new Date(item.updated_at);
      if (Number.isNaN(date.getTime())) return "";
      return date.toLocaleString("zh-CN", {month:"short", day:"numeric", hour:"2-digit", minute:"2-digit", hour12:false});
    },
    sessionTitle(item) {
      return this.titles[item.session_id] || "会话 · " + item.session_id.slice(-6);
    },
    openRail() {
      this.railOpen = true;
      this.$nextTick(() => {
        if (this.railOpen) this.$refs.railClose?.focus({preventScroll:true});
      });
    },
    closeRail(restoreFocus = true) {
      if (!this.railOpen) return;
      this.railOpen = false;
      if (restoreFocus) this.$nextTick(() => {
        if (!this.railOpen) this.$refs.menu?.focus({preventScroll:true});
      });
    },
    dockRail() {
      if (this.railOpen && !this.$refs.menu?.getClientRects().length) {
        this.closeRail(false);
        this.$refs.rail.querySelector(".chat-new")?.focus({preventScroll:true});
      }
    },
    railKey(event) {
      if (!this.railOpen) return;
      if (event.key === "Escape") {
        event.preventDefault(); event.stopPropagation(); this.closeRail();
      } else if (event.key === "Tab") {
        const items = Array.from(this.$refs.rail.querySelectorAll("button:not(:disabled),a[href]"))
          .filter(el => el.getClientRects().length);
        const target = event.shiftKey ? items.at(-1) : items[0];
        const end = event.shiftKey ? items[0] : items.at(-1);
        if (event.target === end && target) {
          event.preventDefault();
          target.focus({preventScroll:true});
        }
      }
    },
    openMemory() {
      this.closeRail(false);
      this.view = "memory";
      this.$nextTick(() => this.$refs.back?.focus({preventScroll:true}));
    },
    returnToChat() {
      this.view = "chat";
      this.$nextTick(() => {
        const launcher = [this.$refs.memoryShortcut, this.$refs.memoryLink].find(el => el?.getClientRects().length);
        launcher?.focus({preventScroll:true});
      });
    },
  },
  template: `
    <div class="assistant-workspace" :class="{'rail-open': railOpen}" @keydown="railKey">
      <button v-if="railOpen" class="chat-rail-scrim" type="button" tabindex="-1" aria-label="关闭会话导航" @click="closeRail()"></button>
      <aside ref="rail" class="chat-rail" :id="titleId + '-rail'" aria-label="会话导航">
        <div class="chat-rail-heading"><MessagesSquare aria-hidden="true"/><strong>会话</strong>
          <button ref="railClose" class="chat-rail-close" type="button" aria-label="收起历史会话" @click="closeRail()"><X aria-hidden="true"/></button>
        </div>
        <button type="button" class="chat-new" :disabled="disabled || busy" :aria-current="isDraftEdit && !activeId ? 'true' : undefined" @click="switchTo('')"><Plus aria-hidden="true"/>新会话</button>
        <div class="chat-session-heading">历史会话</div>
        <nav class="chat-sessions" aria-label="历史会话">
          <p v-if="!sessions.length" class="chat-no-sessions">{{busy ? '读取中…' : error ? '会话列表未加载' : '暂无历史会话'}}</p>
          <button v-for="s in sessions" :key="s.session_id" type="button" class="chat-session"
            :disabled="disabled || busy" :aria-current="s.session_id === activeId ? 'true' : undefined"
            :title="sessionTitle(s)" @click="switchTo(s.session_id)">
            <MessageSquare aria-hidden="true"/><span><strong>{{sessionTitle(s)}}</strong>
              <small>{{sessionDate(s)}}<template v-if="s.turn_count"> · {{s.turn_count}} 轮</template></small></span>
          </button>
        </nav>
        <div class="chat-rail-footer">
          <button v-if="!isDraftEdit" ref="memoryLink" type="button" aria-label="记忆备注" :aria-pressed="view === 'memory'" @click="openMemory">
            <BookMarked aria-hidden="true"/>记忆备注<span v-if="memories.length" class="chat-count">{{memories.length}}</span></button>
          <a href="/?view=assistant-settings" target="_blank" rel="noopener"><Settings2 aria-hidden="true"/>助手配置</a>
          <button v-if="activeId" type="button" class="chat-delete" :disabled="disabled || busy" @click="removeSession"><Trash2 aria-hidden="true"/>删除会话</button>
        </div>
      </aside>
      <div class="chat-main" :inert="railOpen">
        <header class="chat-header">
          <button ref="menu" class="chat-menu" type="button" aria-label="历史会话" :aria-controls="titleId + '-rail'" :aria-expanded="railOpen" @click="openRail">
            <PanelLeft aria-hidden="true"/></button>
          <span class="chat-header-icon"><GitBranch v-if="isDraft" aria-hidden="true"/><Activity v-else aria-hidden="true"/></span>
          <div class="chat-heading"><small v-if="scopeLabel">{{scopeLabel}}</small><h2 :id="titleId">{{title}}</h2></div>
          <div class="chat-header-actions">
            <button v-if="!isDraftEdit" v-show="view === 'chat'" ref="memoryShortcut" class="chat-memory-shortcut" type="button" aria-label="记忆备注" title="记忆备注" @click="openMemory"><BookMarked aria-hidden="true"/></button>
            <slot name="header-actions"></slot>
          </div>
        </header>
        <span class="chat-sr-only" role="status" aria-atomic="true">{{announcement}}</span>
        <div v-if="error" class="chat-notice" role="alert">
          <CircleAlert aria-hidden="true"/><span>{{error}}</span>
          <a v-if="error.includes('配置页')" href="/?view=assistant-settings" target="_blank" rel="noopener">打开配置</a>
          <button type="button" :disabled="busy || disabled" @click="refresh">重试</button>
        </div>
        <div v-show="view === 'chat'" ref="transcript" class="chat-transcript" role="region" aria-label="对话记录" tabindex="0">
          <div v-if="!turns.length && !pendingText" class="chat-empty">
            <span class="chat-empty-icon"><GitBranch v-if="isDraft" aria-hidden="true"/><Activity v-else aria-hidden="true"/></span>
            <h3>{{introduction.title}}</h3>
            <p>{{introduction.text}}</p>
            <div class="chat-suggestions">
              <button v-for="example in examples" :key="example.title" type="button" :disabled="busy || disabled" @click="$emit('suggest', example.prompt)">
                <span class="chat-suggestion-copy"><strong>{{example.title}}</strong><small>{{example.subtitle}}</small></span><ArrowUpRight aria-hidden="true"/>
              </button>
            </div>
          </div>
          <ol v-else class="chat-turns">
            <li v-for="(turn,i) in turns" :key="activeId + ':' + i" class="chat-turn">
              <div class="chat-message is-user"><div class="chat-role"><UserRound aria-hidden="true"/>你</div><p class="chat-bubble">{{turn.question}}</p></div>
              <div class="chat-message is-assistant">
                <div class="chat-role"><Bot aria-hidden="true"/>助手</div><p class="chat-bubble">{{turn.answer}}</p>
                <slot v-if="i === turns.length - 1" name="latest-result"></slot>
                <details v-if="turn.tool_receipts?.length" class="chat-receipts">
                  <summary><Wrench aria-hidden="true"/>工具调用回执（{{turn.tool_receipts.length}}）</summary>
                  <ul><li v-for="(receipt,j) in turn.tool_receipts" :key="receipt.call_id || j">
                    <strong>{{receipt.tool}}</strong> · {{ {succeeded:'已完成',failed:'失败',unavailable:'工具不可用'}[receipt.status] || receipt.status }}
                    <dl><dt>调用编号</dt><dd>{{receipt.call_id}}</dd><dt>参数 SHA-256</dt><dd>{{receipt.arguments_sha256}}</dd><dt>结果 SHA-256</dt><dd>{{receipt.result_sha256}}</dd></dl>
                  </li></ul>
                </details>
              </div>
            </li>
            <li v-if="pendingText" class="chat-turn chat-pending">
              <div class="chat-message is-user"><div class="chat-role"><UserRound aria-hidden="true"/>你</div><p class="chat-bubble">{{pendingText}}</p></div>
              <div class="chat-message is-assistant"><div class="chat-role"><Bot aria-hidden="true"/>助手</div>
                <p class="chat-wait" role="status">{{isDraftEdit && !emptyCanvas ? '正在生成修改预览…' : isDraft ? '正在生成流程草稿…' : '正在分析运行记录…'}}</p></div>
            </li>
          </ol>
        </div>
        <section v-if="view === 'memory'" class="chat-memory" aria-label="记忆备注">
          <button ref="back" type="button" class="chat-back" @click="returnToChat"><ArrowLeft aria-hidden="true"/>返回对话</button>
          <h3>记忆备注<span v-if="memories.length" class="chat-count">{{memories.length}}</span></h3>
          <form v-if="activeId" @submit.prevent="saveNote" class="chat-note-form">
            <label class="wf-field">记住一条备注<input v-model="note" :disabled="busy || disabled" maxlength="1000" placeholder="输入需要保留的约定或观察" required></label>
            <button type="submit" class="wf-command" :disabled="busy || disabled || !note.trim()">保存备注</button>
          </form>
          <p v-else>选择历史会话或发送第一条消息后，可以保存备注。</p>
          <AssistantMemoryRecord v-for="memory in memories" :key="scope + ':' + activeId + ':' + memory.id" :memory="memory"
            :scope="scope" :disabled="busy || disabled" :execute="action" :reload="refreshMemories"
            @updated="updateMemory" @forgotten="id => memories = memories.filter(item => item.id !== id)" />
        </section>
        <div v-show="view === 'chat'" class="chat-composer-slot"><slot name="composer"></slot></div>
      </div>
    </div>`,
};
