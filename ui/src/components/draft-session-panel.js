import { workflowApi } from "../workflow-api.js";
import { canonicalGraphJson, cloneJson } from "../workflow-graph.js";
import { createRequestId } from "../request-id.js";
import AssistantComposer from "./assistant-composer.js";
import AssistantConversation from "./assistant-conversation.js";

const stalePreview = "画布已更改，请根据当前草稿重新生成预览。";

function sameBase(first, second) {
  return first.revision === second.revision && canonicalGraphJson(first.graph) === canonicalGraphJson(second.graph);
}

function previewKey(workflowId, sessionId) {
  return `draft-session-preview:${workflowId}:${sessionId}`;
}

export default {
  name: "DraftSessionPanel",
  components: {AssistantConversation, AssistantComposer},
  props: {
    workflowId: {type: String, required: true},
    snapshot: {type: Function, required: true},
    applyPreview: {type: Function, required: true},
    emptyCanvas: Boolean,
    disabled: Boolean,
  },
  emits: ["preview"],
  data() {
    return {
      sessionId: "", prompt: "", preview: null, request: null, pendingText: "", error: "", notice: "",
      historyReady: false, conversationBusy: false, generating: false, epoch: 0,
    };
  },
  watch: {
    workflowId: {
      immediate: true,
      handler(workflowId) {
        this.epoch++;
        this.sessionId = ""; this.prompt = ""; this.request = null; this.pendingText = "";
        this.error = ""; this.notice = ""; this.historyReady = false;
        this.conversationBusy = false; this.generating = false; this.showPreview(null);
        if (workflowId) {
          const key = "draft-session-prompt:" + workflowId;
          try {
            this.prompt = sessionStorage.getItem(key) || "";
            sessionStorage.removeItem(key);
          } catch { /* Editing also works with browser storage disabled. */ }
        }
      },
    },
  },
  beforeUnmount() { this.epoch++; this.showPreview(null); },
  methods: {
    showPreview(value) {
      this.preview = value;
      this.$emit("preview", value?.graph || null);
    },
    selectSession(id, turns) {
      this.epoch++;
      if (this.historyReady) this.prompt = "";
      this.sessionId = id; this.historyReady = true; this.request = null;
      this.generating = false; this.pendingText = ""; this.notice = ""; this.error = "";
      this.showPreview(null);
      if (!id) return;
      const key = previewKey(this.workflowId, id);
      try {
        const stored = JSON.parse(sessionStorage.getItem(key));
        if (!stored) return;
        const last = turns.at(-1);
        if (stored.workflowId !== this.workflowId || stored.sessionId !== id || !last
          || stored.turnCount !== turns.length || stored.prompt !== last.question || stored.summary !== last.answer
          || !stored.base?.graph || !Array.isArray(stored.graph?.nodes) || !Array.isArray(stored.graph?.edges)
          || !Array.isArray(stored.issues)) {
          sessionStorage.removeItem(key);
          return;
        }
        if (!sameBase(stored.base, this.snapshot())) {
          sessionStorage.removeItem(key);
          this.notice = stalePreview;
          return;
        }
        this.showPreview(stored);
      } catch { /* Missing or unreadable tab storage leaves the history available. */ }
    },
    discard() {
      if (this.preview) {
        try { sessionStorage.removeItem(previewKey(this.workflowId, this.sessionId)); } catch {}
      }
      this.showPreview(null);
      this.notice = ""; this.error = "";
    },
    suggest(prompt) {
      this.prompt = prompt;
      this.$nextTick(() => this.$refs.composer?.focus());
    },
    async generate() {
      const prompt = this.prompt.trim();
      if (!prompt || !this.workflowId || !this.historyReady || this.generating || this.disabled || this.conversationBusy) return;
      const epoch = ++this.epoch, workflowId = this.workflowId;
      const current = () => this.epoch === epoch && this.workflowId === workflowId;
      this.error = ""; this.notice = ""; this.pendingText = prompt; this.generating = true;
      try {
        const base = cloneJson(this.snapshot());
        const signature = JSON.stringify([workflowId, this.sessionId, prompt, base.revision, canonicalGraphJson(base.graph)]);
        if (this.request?.signature !== signature) this.request = {signature, id:createRequestId()};
        const result = await workflowApi.proposeDraft(prompt, this.sessionId, this.request.id, {
          workflow_id:workflowId, base_graph:base.graph,
        });
        if (!current()) return;
        if (!result.session_id || (this.sessionId && result.session_id !== this.sessionId)
          || !Array.isArray(result.graph?.nodes) || !Array.isArray(result.graph?.edges)) {
          throw new Error("助手返回的预览无效，请重试。");
        }
        this.discard();
        this.request = null; this.sessionId = result.session_id;
        const conversation = this.$refs.conversation;
        conversation.record(this.sessionId, prompt, result.summary, result.tool_receipts);
        if (!sameBase(base, this.snapshot())) throw new Error(stalePreview);
        this.prompt = "";
        const preview = {
          workflowId, sessionId:this.sessionId, turnCount:conversation.turns.length, prompt,
          base, graph:result.graph, summary:result.summary, issues:result.issues || [],
        };
        this.showPreview(preview);
        try { sessionStorage.setItem(previewKey(workflowId, this.sessionId), JSON.stringify(preview)); }
        catch { this.notice = "浏览器未保存预览，刷新后需重新生成。"; }
      } catch (error) {
        if (current()) this.error = error.message;
      } finally {
        if (current()) { this.pendingText = ""; this.generating = false; }
      }
    },
    apply() {
      if (!this.preview || this.generating || this.disabled || this.conversationBusy) return;
      const {base, graph} = this.preview;
      try {
        if (!sameBase(base, this.snapshot())) {
          this.discard();
          throw new Error(stalePreview);
        }
        this.applyPreview({base, graph});
        this.discard();
        this.notice = "已应用到画布，可继续编辑并保存草稿。";
      } catch (error) { this.error = error.message; }
    },
  },
  template: `
    <section v-if="workflowId" class="draft-session-panel" aria-label="草稿编辑会话">
      <AssistantConversation :key="workflowId" ref="conversation" title="草稿编辑会话"
        :scope="'draft:' + workflowId" :empty-canvas="emptyCanvas" :pending-text="pendingText" :disabled="generating"
        @selected="selectSession" @busy="conversationBusy = $event" @suggest="suggest">
        <template #latest-result>
          <section v-if="preview" class="chat-artifact" aria-label="待应用的修改">
            <header class="chat-artifact-heading"><h3>{{emptyCanvas ? '流程预览' : '修改预览'}}</h3>
              <span class="chat-artifact-count">{{preview.graph.nodes.length}} 个节点 · {{preview.graph.edges.length}} 条连线</span>
            </header>
            <ul v-if="preview.issues.length" class="chat-artifact-issues">
              <li v-for="(issue,i) in preview.issues" :key="i">{{issue}}</li>
            </ul>
            <div class="draft-preview-actions">
              <button type="button" class="wf-command" :disabled="disabled || generating || conversationBusy" @click="apply">应用到草稿</button>
              <button type="button" class="wf-command" :disabled="generating || conversationBusy" @click="discard">放弃预览</button>
            </div>
          </section>
        </template>
        <template #composer>
          <p v-if="notice" class="draft-session-notice" role="status">{{notice}}</p>
          <AssistantComposer ref="composer" :model-value="prompt" label="草稿修改要求" :maxlength="4000"
            :placeholder="emptyCanvas ? '描述实验目标和步骤，生成第一版流程…' : '描述想修改的步骤、参数或连接…'" action="生成预览" pending-label="正在生成"
            :pending="generating" :error="error" :disabled="disabled || !historyReady || conversationBusy"
            @update:model-value="prompt = $event; error = ''" @send="generate" />
        </template>
      </AssistantConversation>
    </section>`,
};
