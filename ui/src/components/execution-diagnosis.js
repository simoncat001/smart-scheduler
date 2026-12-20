import { ArrowUpRight, FileSearch } from "lucide-vue-next";
import { workflowApi } from "../workflow-api.js";
import { createRequestId } from "../request-id.js";
import AssistantConversation from "./assistant-conversation.js";
import AssistantComposer from "./assistant-composer.js";

export default {
  name: "ExecutionDiagnosis",
  components: { AssistantConversation, AssistantComposer, ArrowUpRight, FileSearch },
  props: {
    execution: { type: Object, required: true },
    packages: { type: Array, required: true },
  },
  emits: ["inspect-node"],
  data() {
    return {
      question: "", pending: false, pendingText: "", result: null, error: "", epoch: 0,
      sessionId: "", conversationBusy: false, requestId: "",
    };
  },
  beforeUnmount() { this.invalidate(); },
  methods: {
    selectSession(id) {
      this.invalidate();
      this.requestId = "";
      this.result = null;
      this.sessionId = id;
      this.question = "";
    },
    editQuestion(value) {
      this.question = value;
      this.requestId = "";
      this.error = "";
    },
    suggest(text) {
      if (this.pending || this.conversationBusy) return;
      this.editQuestion(text);
      this.$nextTick(() => this.$refs.composer?.focus());
    },
    invalidate() {
      this.epoch++;
      this.pendingText = "";
      this.error = "";
      this.pending = false;
    },
    async ask() {
      const question = this.question.trim();
      if (!question || this.pending || this.conversationBusy) return;
      this.error = "";
      const epoch = ++this.epoch;
      this.pendingText = question;
      this.pending = true;
      try {
        this.requestId ||= createRequestId();
        const result = await workflowApi.diagnose(this.execution.id, question, this.sessionId, this.requestId);
        if (epoch !== this.epoch) return;
        this.requestId = "";
        this.question = "";
        this.result = result;
        this.sessionId = result.session_id;
        this.$refs.conversation.record(this.sessionId, question, result.answer, result.tool_receipts);
      } catch (error) {
        if (epoch === this.epoch) this.error = error.message;
      } finally {
        if (epoch === this.epoch) { this.pending = false; this.pendingText = ""; }
      }
    },
    nodeTarget(id) {
      const runtime = this.execution.workflow_runtime;
      const state = runtime?.nodes?.find(node => node.node_run_id === id);
      if (state && runtime.graph?.nodes?.some(node => node.id === state.node_id)) return state.node_run_id;
    },
    evidenceHref(evidence) {
      if (evidence.kind === "run" && evidence.target_id === this.execution.id) return "#execution-summary";
      if (evidence.kind === "package" && this.packages.some(item => String(item.id) === evidence.target_id)) {
        return "#execution-package-" + encodeURIComponent(evidence.target_id);
      }
      return null;
    },
  },
  template: `
    <section class="panel assistant-panel" aria-labelledby="execution-diagnosis-title">
      <AssistantConversation ref="conversation" :scope="'execution:' + execution.id" title="运行诊断助手"
        :disabled="pending" :pending-text="pendingText"
        @selected="selectSession" @busy="conversationBusy = $event" @suggest="suggest">
        <template #latest-result>
          <section v-if="result?.evidence.length" class="chat-artifact" aria-label="依据记录">
            <header class="chat-artifact-heading">
              <span class="chat-artifact-icon"><FileSearch :size="18" aria-hidden="true" /></span>
              <h3>依据记录</h3><span class="chat-artifact-count">{{ result.evidence.length }} 项</span>
            </header>
            <ul class="chat-evidence">
              <li v-for="item in result.evidence" :key="item.id">
                <button v-if="item.kind === 'node' && nodeTarget(item.target_id)" type="button" class="assistant-link" @click="$emit('inspect-node',item.target_id)">{{ item.label }} <ArrowUpRight :size="14" aria-hidden="true" /></button>
                <a v-else-if="evidenceHref(item)" :href="evidenceHref(item)">{{ item.label }} <ArrowUpRight :size="14" aria-hidden="true" /></a>
                <span v-else>{{ item.label }}（{{ item.target_id }}）</span>
              </li>
            </ul>
          </section>
        </template>
        <template #composer>
          <AssistantComposer ref="composer" :model-value="question" label="关于本次运行的问题" :maxlength="2000"
            placeholder="询问本轮运行状态、等待原因或数据包…" action="分析本次运行" pending-label="正在分析"
            :error="error" :pending="pending" :disabled="conversationBusy" @update:model-value="editQuestion" @send="ask" />
        </template>
      </AssistantConversation>
    </section>`,
};
