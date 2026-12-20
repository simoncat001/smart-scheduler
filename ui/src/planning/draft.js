import { workflowApi } from "../workflow-api.js";
import Modal from "./modal.js";

// Only exact, existing numeric keys are eligible. A dotted key is never
// interpreted as a write path through arbitrary objects.
export function parameterChanges(node, values) {
  const params = node?.runtime_params || {};
  return Object.entries(values).filter(([key, value]) =>
    Object.hasOwn(params, key) && Number.isFinite(params[key]) && Number.isFinite(value)
  ).map(([key, value]) => ({ key, before: params[key], value }));
}

export function revisedGraph(graph, nodeId, values) {
  const node = graph.nodes.find(item => item.id === nodeId);
  const changes = parameterChanges(node, values);
  if (!changes.length) throw Error("该节点没有可替换的同名数值参数。");
  const updated = { ...node.runtime_params, ...Object.fromEntries(changes.map(item => [item.key, item.value])) };
  return { ...graph, nodes: graph.nodes.map(item => item === node ? { ...item, runtime_params: updated } : item) };
}

export default {
  components: { Modal },
  props: { parameters: Object },
  emits: ["close", "saved"],
  data() {
    return { drafts: [], draftId: "", draft: null, nodeId: "", busy: false, confirmed: false, error: "" };
  },
  computed: {
    node() { return this.draft?.graph.nodes.find(item => item.id === this.nodeId); },
    changes() { return parameterChanges(this.node, this.parameters); },
    missing() { return Object.keys(this.parameters).filter(key => !this.changes.some(item => item.key === key)); },
  },
  async mounted() {
    this.busy = true;
    try { this.drafts = await workflowApi.list(); }
    catch (error) { this.error = error.message; }
    finally { this.busy = false; }
  },
  methods: {
    async read() {
      this.confirmed = false;
      this.error = this.nodeId = "";
      this.draft = null;
      if (!this.draftId) return;
      this.busy = true;
      try {
        const draft = await workflowApi.read(this.draftId);
        if (draft.id !== this.draftId) throw Error("读取到的草稿不一致。");
        this.draft = draft;
      } catch (error) { this.error = error.message; }
      finally { this.busy = false; }
    },
    async save() {
      if (!this.confirmed || this.busy || !this.node || !this.changes.length) return;
      this.busy = true;
      this.error = "";
      try {
        const { id, revision, name, graph } = this.draft;
        await workflowApi.save(id, revision, revisedGraph(graph, this.nodeId, this.parameters), name);
        this.$emit("saved", { id, name });
      } catch (error) {
        this.error = error.status === 409 ? "草稿已被修改，请重新读取并核对参数。" : error.message;
        this.confirmed = false;
      } finally { this.busy = false; }
    },
  },
  template: `
    <Modal heading="将推荐参数写入草稿" :busy="busy" @close="$emit('close')">
      <div class="pc-stack">
        <label>目标草稿<select v-model="draftId" @change="read" :disabled="busy">
          <option value="">选择草稿</option><option v-for="d in drafts" :key="d.id" :value="d.id">{{ d.name }} · {{ d.id.slice(0,8) }}</option>
        </select></label>
        <label v-if="draft">目标节点<select v-model="nodeId" @change="confirmed=false" :disabled="busy">
          <option value="">选择节点</option><option v-for="n in draft.graph.nodes" :key="n.id" :value="n.id">{{ n.label }} · {{ n.id }}</option>
        </select></label>
        <template v-if="node">
          <p v-for="item in changes" :key="item.key"><b>{{ item.key }}</b> 从 {{ item.before }} 改为 {{ item.value }}</p>
          <small v-if="missing.length">未匹配到同名数值参数，跳过 {{ missing.join('、') }}</small>
          <label v-if="changes.length" class="pc-check"><input type="checkbox" v-model="confirmed" />已核对参数和单位，仅保存草稿，不发布或启动实验</label>
        </template>
        <p v-if="error" class="pc-error" role="alert">{{ error }}
          <button v-if="draftId" class="pc-link" @click="read" :disabled="busy">重新读取</button></p>
        <button class="pc-btn primary" :disabled="!confirmed || !changes.length || busy" @click="save">确认写入草稿</button>
      </div>
    </Modal>`,
};
