import { Check, GitBranch, MessagesSquare, X } from "lucide-vue-next";
import { workflowApi } from "../workflow-api.js";
import { createRequestId } from "../request-id.js";
import { TYPE_LABELS } from "../workflow-graph.js";
import AssistantConversation from "./assistant-conversation.js";
import AssistantComposer from "./assistant-composer.js";

export default {
  name: "WorkflowDraftAssistant",
  components: { AssistantConversation, AssistantComposer, Check, GitBranch, MessagesSquare, X },
  props: { disabled: Boolean },
  emits: ["created"],
  data() {
    return {
      prompt: "", name: "", preview: null, saved: null, generating: false, saving: false,
      pendingText: "", error: "", saveError: "", epoch: 0, typeLabels: TYPE_LABELS,
      sessionId: "", conversationBusy: false, opened: false, requestId: "",
    };
  },
  beforeUnmount() { this.epoch++; },
  methods: {
    async open() {
      this.opened = true;
      await this.$nextTick();
      this.$refs.dialog.showModal();
      if (window.matchMedia("(pointer: fine)").matches) this.$refs.composer?.focus();
    },
    selectSession(id) {
      this.invalidate();
      this.requestId = "";
      this.sessionId = id;
      this.prompt = "";
      this.preview = null;
      this.saved = null;
      this.saveError = "";
    },
    editPrompt(value) {
      this.prompt = value;
      this.requestId = "";
      this.error = "";
    },
    suggest(text) {
      if (this.generating || this.saving || this.conversationBusy) return;
      this.editPrompt(text);
      this.$nextTick(() => this.$refs.composer?.focus());
    },
    invalidate() {
      this.epoch++;
      this.generating = false;
      this.pendingText = "";
      this.error = "";
    },
    close() {
      if (!this.saving) this.$refs.dialog.close();
    },
    async generate() {
      const prompt = this.prompt.trim();
      if (!prompt || this.generating || this.saving || this.conversationBusy) return;
      this.error = "";
      const epoch = ++this.epoch;
      this.pendingText = prompt;
      this.generating = true;
      try {
        this.requestId ||= createRequestId();
        const preview = await workflowApi.proposeDraft(prompt, this.sessionId, this.requestId);
        if (this.epoch !== epoch) return;
        this.requestId = "";
        this.prompt = "";
        this.preview = preview;
        this.saved = null;
        this.saveError = "";
        this.sessionId = preview.session_id;
        this.$refs.conversation.record(this.sessionId, prompt, preview.summary, preview.tool_receipts);
        this.name = prompt.split(/\n/)[0].slice(0, 60);
      } catch (error) {
        if (this.epoch === epoch) this.error = error.message;
      } finally {
        if (this.epoch === epoch) { this.generating = false; this.pendingText = ""; }
      }
    },
    async saveNew() {
      const name = this.name.trim();
      if (!name || !this.preview || this.saving || this.generating || this.saved || this.conversationBusy) return;
      this.saving = true;
      this.saveError = "";
      const epoch = this.epoch;
      try {
        const saved = await workflowApi.create(name, this.preview.graph);
        if (this.epoch !== epoch) return;
        this.saved = saved;
        this.$emit("created", saved);
      } catch (error) {
        if (this.epoch === epoch) this.saveError = error.message;
      } finally {
        if (this.epoch === epoch) this.saving = false;
      }
    },
  },
  template: `
    <button type="button" class="wf-command chat-trigger" :disabled="disabled" @click="open">
      <MessagesSquare :size="16" aria-hidden="true" /> AI 编排助手
    </button>
    <dialog ref="dialog" class="assistant-dialog" aria-labelledby="draft-assistant-title" @cancel.prevent="close">
      <AssistantConversation v-if="opened" ref="conversation" title="流程编排助手" scope="draft"
        :disabled="generating || saving" :pending-text="pendingText"
        @selected="selectSession" @busy="conversationBusy = $event" @suggest="suggest">
        <template #header-actions>
          <button class="chat-header-close" type="button" aria-label="关闭" title="关闭" :disabled="saving" @click="close">
            <X :size="18" aria-hidden="true" />
          </button>
        </template>
        <template #latest-result>
          <section v-if="preview" class="chat-artifact" aria-label="草稿预览">
            <header class="chat-artifact-heading">
              <span class="chat-artifact-icon"><GitBranch :size="18" aria-hidden="true" /></span>
              <h3>草稿预览</h3>
              <span class="chat-artifact-count">{{ preview.graph.nodes.length }} 个节点 · {{ preview.graph.edges.length }} 条连线</span>
            </header>
            <details class="chat-artifact-disclosure">
              <summary>查看节点与连线</summary>
              <ol class="chat-artifact-nodes">
                <li v-for="node in preview.graph.nodes" :key="node.id"><strong>{{ node.label }}</strong> · {{ typeLabels[node.type] || node.type }} <code>{{ node.id }}</code></li>
              </ol>
              <ul v-if="preview.graph.edges.length">
                <li v-for="(edge,i) in preview.graph.edges" :key="i">{{ edge.source }} → {{ edge.target }} <span v-if="edge.route">· {{ edge.route }}</span></li>
              </ul>
            </details>
            <details class="chat-artifact-disclosure"><summary>查看完整流程 JSON</summary><pre>{{ JSON.stringify(preview.graph,null,2) }}</pre></details>
            <div v-if="preview.issues.length" class="chat-artifact-issues"><h4>待处理项</h4><ul><li v-for="(issue,i) in preview.issues" :key="i">{{ issue }}</li></ul></div>
            <div v-if="saved" class="chat-artifact-saved" role="status">
              <Check :size="16" aria-hidden="true" /> 已创建「{{ saved.name }}」
              <a :href="'/?view=workflow-builder&workflow_id=' + encodeURIComponent(saved.id)" target="_blank" rel="noopener">在新标签页编辑草稿</a>
            </div>
            <form v-else class="chat-artifact-save" @submit.prevent="saveNew">
              <label class="wf-field">新草稿名称<input v-model="name" maxlength="120" :disabled="saving || generating" required></label>
              <button class="wf-command" :disabled="saving || generating || conversationBusy || !name.trim()">{{ saving ? '正在保存…' : '保存为新草稿' }}</button>
              <p v-if="saveError" class="chat-composer-error" role="alert">{{ saveError }}</p>
            </form>
          </section>
        </template>
        <template #composer>
          <AssistantComposer ref="composer" :model-value="prompt" label="流程需求" :maxlength="4000"
            placeholder="描述流程，或继续修改刚才的草稿…" action="生成预览" pending-label="正在生成"
            :error="error" :pending="generating" :disabled="saving || conversationBusy" @update:model-value="editPrompt" @send="generate" />
        </template>
      </AssistantConversation>
    </dialog>`,
};
