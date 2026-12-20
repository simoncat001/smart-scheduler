import { defineAsyncComponent, markRaw } from "vue";
import { VueFlow } from "@vue-flow/core";
import { ArrowLeft, Plus, Copy, Trash2, Save, Check, Upload, Link, ZoomIn, ZoomOut, Maximize, Download, Play, ChartGantt } from "lucide-vue-next";
import WorkflowNode from "./workflow-node.js";
import RuntimeParameterEditor from "./runtime-parameter-editor.js";
import NodeConfigForm from "./node-config-form.js";
import DraftSessionPanel from "./draft-session-panel.js";
import WorkflowDraftAssistant from "./workflow-draft-assistant.js";
import { workflowApi, WorkflowDraftSession, EllipsometerTestStart, WorkflowRunStart } from "../workflow-api.js";
import { cloneJson, normalizeWorkflowGraph, validateEditorGraph, deleteWorkflowNode, duplicateWorkflowNode, createWorkflowNode, connectWorkflowPorts, toFlowGraph, previewFlowGraph, canonicalGraphJson, ellipsometerBindings, RETIRED_MODEL_NODE_TYPE, TYPE_LABELS } from "../workflow-graph.js";

function objectJson(text, label) {
  const value = JSON.parse(text);
  if (!value || Array.isArray(value) || typeof value !== "object") throw new Error(`${label} 必须是 JSON 对象`);
  return value;
}

export default {
  name: "WorkflowBuilder",
  components: { VueFlow, WorkflowNode, RuntimeParameterEditor, NodeConfigForm, DraftSessionPanel, WorkflowDraftAssistant, ArrowLeft, Plus, Copy, Trash2, Save, Check, Upload, Link, ZoomIn, ZoomOut, Maximize, Download, Play, ChartGantt,
    Preflight: defineAsyncComponent(() => import("../planning/preflight.js")),
  },
  props: { theme: String }, emits: ["toggle-theme"],
  data() {
    return {
      sessionMode: false, proposalGraph: null, preflight: null,
      session: new WorkflowDraftSession(), types: [], drafts: [], versions: [], schedules: [],
      draftKey: "", versionKey: "", scheduleKey: "", selectedId: "", selectedEdge: null,
      testGraph: null, workflowStart: null, testStart: markRaw(new EllipsometerTestStart()),
      flowNodes: [], flowEdges: [], flow: null, busy: false, loading: true, errors: [], notice: "", noticeTone: "neutral",
      configJson: "{}", inputsJson: "{}", outputsJson: "{}", constantsJson: "{}", formDirty: false,
      runtimeParamsDraft: {}, runtimeError: "", configError: "",
      scheduleParameters: null, scheduleOverrides: {}, scheduleErrors: {}, scheduleDirty: false,
      parametersLoading: false, parameterEpoch: 0,
      connectForm: { source: "", target: "", source_port: "", target_port: "", route: "" },
      TYPE_LABELS, loadEpoch: 0, needsFit: true,
    };
  },
  computed: {
    readonly() { return this.session.readonly; },
    editable() { return !this.readonly && !this.busy && !this.loading && !this.proposalGraph; },
    sessionWorkspace() { return this.sessionMode && this.session.id && !this.readonly; },
    previewChanges() {
      if (!this.proposalGraph) return [];
      const changes = [];
      for (const node of this.flowNodes) {
        if (node.data.change) changes.push({title:node.data.change + "节点 · " + node.data.definition.label, edits:node.data.edits || []});
      }
      for (const edge of this.flowEdges) {
        if (edge.data.change) {
          const {source_port, target_port, route} = edge.data.definition;
          const source = source_port ? edge.source + "." + source_port : edge.source;
          const target = target_port ? edge.target + "." + target_port : edge.target;
          const endpoints = source + " → " + target + (route ? " · " + route : "");
          changes.push({title:edge.data.change + "连线 · " + endpoints, edits:[]});
        }
      }
      if (this.proposalGraph.messaging_version !== this.session.graph.messaging_version) {
        changes.push({title:"修改消息协议", edits:[{field:"消息协议", before:this.session.graph.messaging_version, after:this.proposalGraph.messaging_version}]});
      }
      return changes;
    },
    selectedNode() { return this.session.displayGraph.nodes.find(node => node.id === this.selectedId) || null; },
    selectedType() { return this.types.find(type => type.type === this.selectedNode?.type); },
    nodeEditable() { return this.editable && this.selectedNode && this.selectedNode.type !== RETIRED_MODEL_NODE_TYPE; },
    pendingChanges() { return this.session.dirty || this.formDirty || this.scheduleDirty; },
    messagingVersion: {
      get() { return this.session.displayGraph.messaging_version; },
      set(value) { if (!this.readonly) this.session.graph.messaging_version = Number(value); },
    },
    publishReady() { return this.editable && this.session.id && !this.pendingChanges; },
    testBindings() { return ellipsometerBindings(this.session.displayGraph, this.testGraph); },
    sourcePorts() { return Object.keys(this.session.displayGraph.nodes.find(n => n.id === this.connectForm.source)?.outputs || {}); },
    targetPorts() { return Object.keys(this.session.displayGraph.nodes.find(n => n.id === this.connectForm.target)?.inputs || {}); },
  },
  watch: {
    pendingChanges(dirty) { if (dirty && this.noticeTone === "success") this.notice = ""; },
  },
  async mounted() {
    window.addEventListener("beforeunload", this.guardUnload);
    const query = new URLSearchParams(location.search);
    this.sessionMode = query.get("assistant") === "1" && Boolean(query.get("workflow_id"));
    try {
      this.types = (await workflowApi.types()).filter(entry => !["data_collect", RETIRED_MODEL_NODE_TYPE].includes(entry.type));
      if (!this.sessionMode) {
        this.testGraph = (await workflowApi.ellipsometerTest()).graph;
        this.drafts = await workflowApi.list();
      }
      this.schedules = await workflowApi.schedules();
      if (query.get("workflow_id")) await this.loadDraft(query.get("workflow_id"), false);
      else if (query.has("new")) await this.newDraft(false);
      else if (this.testStart.request) await this.newDraft(false);
      else if (this.drafts.length) await this.loadDraft(this.drafts[0].id, false);
      else await this.newDraft(false);
    } catch (error) { this.showError(error); }
    finally { this.loading = false; }
    if (!this.sessionMode && query.get("assistant") === "1") this.$refs.draftAssistant?.open();
  },
  beforeUnmount() { this.loadEpoch += 1; this.parameterEpoch += 1; window.removeEventListener("beforeunload", this.guardUnload); },
  methods: {
    guardUnload(event) { if (this.pendingChanges) { event.preventDefault(); event.returnValue = ""; } },
    discardAllowed() { return !this.pendingChanges || window.confirm("放弃当前未保存的编辑？"); },
    showError(error) { this.notice = error.message; this.noticeTone = "error"; },
    async action(callback) {
      if (this.busy) return;
      this.busy = true; this.notice = "";
      try { await callback(); } catch (error) { this.showError(error); }
      finally { this.busy = false; }
    },
    updateDraftUrl() {
      const query = new URLSearchParams({view:"workflow-builder", workflow_id:this.session.id});
      if (this.sessionMode) query.set("assistant", "1");
      globalThis.window?.history?.replaceState(null, "", "/?" + query);
    },
    openSession() {
      this.sessionMode = true;
      this.updateDraftUrl();
    },
    previewSchedule() {
      if (this.busy || this.loading || this.proposalGraph || !this.applyNode()) return;
      const graph = this.session.displayGraph;
      this.errors = validateEditorGraph(graph);
      if (this.errors.length) return;
      this.preflight = { workflow_id: this.session.id || null, graph: cloneJson(graph) };
    },
    snapshot() {
      if (this.loading || this.busy || this.readonly || !this.session.id) throw new Error("当前草稿暂时无法编辑");
      if (!this.applyNode()) throw new Error(this.notice);
      return {workflowId:this.session.id, revision:this.session.revision, graph:cloneJson(this.session.graph)};
    },
    setPreview(graph) {
      if (graph === null && !this.proposalGraph) return;
      this.proposalGraph = graph ? normalizeWorkflowGraph(graph) : null;
      this.syncFlow(true);
    },
    applyPreview({base, graph}) {
      const current = this.snapshot();
      if (base.workflowId !== current.workflowId || base.revision !== current.revision ||
          canonicalGraphJson(base.graph) !== canonicalGraphJson(current.graph)) {
        throw new Error("画布已更改，请根据当前草稿重新生成预览。");
      }
      this.session.graph = normalizeWorkflowGraph(graph);
      this.session.generation++;
      this.proposalGraph = null;
      this.errors = [];
      const selection = this.session.graph.nodes.find(node => node.id === this.selectedId) || this.session.graph.nodes[0];
      this.selectNode(selection?.id || "");
      this.syncFlow(true);
    },
    syncFlow(fit = false) {
      const mapped = this.proposalGraph ? previewFlowGraph(this.session.graph, this.proposalGraph) : toFlowGraph(this.session.displayGraph);
      this.flowNodes = mapped.nodes; this.flowEdges = mapped.edges;
      if (fit) this.needsFit = true;
      if (this.flow) this.$nextTick(() => { this.flow.updateNodeInternals(); if (this.needsFit) this.fit(); });
    },
    initialized(flow) { this.flow = markRaw(flow); if (this.needsFit) this.$nextTick(this.fit); },
    nodesInitialized() { if (this.needsFit) this.fit(); },
    async fit() {
      if (!this.flow || !this.flowNodes.length) return;
      const fitted = await this.flow.fitView({ padding: 0.15, minZoom: 0.01, maxZoom: 1, duration: 180 });
      if (fitted) this.needsFit = false;
    },
    selectNode(id) {
      if (this.formDirty && !this.applyNode()) return;
      this.selectedId = id; this.selectedEdge = null;
      const node = this.selectedNode;
      this.configJson = JSON.stringify(node?.config || {}, null, 2);
      this.inputsJson = JSON.stringify(node?.inputs || {}, null, 2);
      this.outputsJson = JSON.stringify(node?.outputs || {}, null, 2);
      this.constantsJson = JSON.stringify(node?.input_values || {}, null, 2);
      this.runtimeParamsDraft = cloneJson(node?.runtime_params || {}); this.runtimeError = ""; this.configError = "";
      this.formDirty = false;
    },
    selectEdge(index) {
      if (this.formDirty && !this.applyNode()) return;
      this.selectedId = ""; this.selectedEdge = index;
    },
    applyNode() {
      if (!this.formDirty || !this.selectedNode || this.readonly) return true;
      try {
        if (this.runtimeError || this.configError) throw new Error(this.runtimeError || this.configError);
        const edits = { config: objectJson(this.configJson, "配置"), runtime_params: cloneJson(this.runtimeParamsDraft), inputs: objectJson(this.inputsJson, "输入端口"), outputs: objectJson(this.outputsJson, "输出端口"), input_values: objectJson(this.constantsJson, "输入常量") };
        Object.assign(this.selectedNode, edits); this.formDirty = false; this.syncFlow();
        return true;
      } catch (error) { this.showError(error); return false; }
    },
    async loadDraft(key, guard = true) {
      if (guard && !this.discardAllowed()) { this.draftKey = this.session.id; return; }
      const epoch = ++this.loadEpoch;
      const draft = await workflowApi.read(key);
      const versions = await workflowApi.versions(key);
      if (epoch !== this.loadEpoch) return;
      this.proposalGraph = null;
      this.session.load(draft); this.workflowStart = markRaw(new WorkflowRunStart(key));
      this.updateDraftUrl();
      this.draftKey = key; this.versions = versions;
      this.versionKey = ""; this.formDirty = false; this.selectedId = ""; this.errors = [];
      this.selectNode(draft.graph.nodes[0]?.id || ""); this.syncFlow(true);
    },
    async newDraft(guard = true, template = true) {
      if (guard && !this.discardAllowed()) return;
      const source = template ? await workflowApi.ellipsometerTest() : { name: "新流程", graph: normalizeWorkflowGraph() };
      if (template) this.testGraph = cloneJson(source.graph);
      if (this.testStart.result) this.testStart = markRaw(new EllipsometerTestStart());
      if (template && this.testStart.request) {
        source.graph = cloneJson(this.testStart.request.graph || source.graph);
        if (!this.testStart.request.graph) {
          source.graph.nodes.find(node => node.id === "experiment").executor.gateway_id = this.testStart.request.experiment_gateway;
          source.graph.nodes.find(node => node.id === "parse").executor.gateway_id = this.testStart.request.parser_gateway;
          for (const node of source.graph.nodes) node.runtime_params = cloneJson(this.testStart.request.node_runtime_params?.[node.id] || {});
          this.testStart.legacyGraph = normalizeWorkflowGraph(source.graph);
        }
      }
      this.sessionMode = false; this.proposalGraph = null;
      this.loadEpoch += 1; this.session.load({ name: source.name, graph: source.graph });
      this.workflowStart = null; globalThis.window?.history?.replaceState(null, "", "/?view=workflow-builder&new=1");
      this.draftKey = ""; this.versionKey = ""; this.versions = []; this.formDirty = false;
      this.selectedId = ""; this.errors = []; this.selectNode(source.graph.nodes[0]?.id || ""); this.syncFlow(true);
    },
    async startTest() {
      if (this.readonly) throw new Error("历史版本只读，请切回当前流程后运行");
      if (!this.applyNode()) return;
      // Honor an unresolved legacy request before introducing the new endpoint.
      if (!this.session.id && this.testStart.request) {
        const result = await this.testStart.start(workflowApi, { ...this.testBindings, graph: cloneJson(this.session.displayGraph) });
        window.location.assign("/?run_id=" + encodeURIComponent(result.run_id)); return;
      }
      if (this.session.id) {
        const pending = this.workflowStart?.workflowId === this.session.id
          ? this.workflowStart : markRaw(new WorkflowRunStart(this.session.id));
        this.workflowStart = pending;
        if (pending.request) {
          const result = await pending.retry(workflowApi);
          window.location.assign("/?workflow_id="+encodeURIComponent(this.session.id)+"&run_id="+encodeURIComponent(result.run_id)); return;
        }
      }
      await this.save();
      this.workflowStart = markRaw(new WorkflowRunStart(this.session.id));
      const result = await this.workflowStart.start(workflowApi, {revision:this.session.revision});
      window.location.assign("/?workflow_id="+encodeURIComponent(this.session.id)+"&run_id="+encodeURIComponent(result.run_id));
    },
    switchVersion() {
      if (!this.applyNode()) { this.versionKey = this.session.published?.id || ""; return; }
      this.session.viewVersion(this.versions.find(version => version.id === this.versionKey) || null);
      this.selectedId = ""; this.selectNode(this.session.displayGraph.nodes[0]?.id || ""); this.syncFlow(true);
    },
    async save() {
      if (!this.applyNode()) return;
      this.errors = validateEditorGraph(this.session.graph).filter(error => error.code !== "empty");
      if (this.errors.length) throw new Error("请先修正流程结构错误");
      await this.session.save(workflowApi);
      this.draftKey = this.session.id;
      if (!this.sessionMode) this.drafts = await workflowApi.list();
      this.updateDraftUrl();
      this.notice = `流程已保存 · 修订 ${this.session.revision}`; this.noticeTone = "success";
    },
    async validate() {
      if (!this.applyNode()) return;
      this.errors = validateEditorGraph(this.session.displayGraph);
      if (this.errors.length) return;
      if (!this.session.id || this.pendingChanges) throw new Error("请先保存草稿，再执行完整校验");
      await workflowApi.validate(this.session.id, this.session.revision);
      this.notice = "校验通过"; this.noticeTone = "success";
    },
    async publish() {
      if (!this.publishReady && !this.busy) return;
      if (this.pendingChanges) throw new Error("请先保存草稿");
      const version = await workflowApi.publish(this.session.id, this.session.revision);
      this.versions = await workflowApi.versions(this.session.id);
      this.versionKey = version.id; this.switchVersion();
      this.notice = `已发布 V${version.version} · 版本只读`; this.noticeTone = "success";
    },
    async bind() {
      if (!this.scheduleKey || !this.versionKey) throw new Error("请选择调度和已发布版本");
      const schedule = this.schedules.find(item => item.id === this.scheduleKey);
      if (!window.confirm(`将「${schedule?.name || this.scheduleKey}」绑定到 V${this.session.published.version}？后续执行将使用此版本。`)) return;
      await workflowApi.bind(this.scheduleKey, this.versionKey);
      await this.loadScheduleParameters();
      this.notice = "版本绑定已保存；未触发执行"; this.noticeTone = "success";
    },
    async selectSchedule(key) {
      if (this.scheduleDirty && !window.confirm("放弃未保存的调度参数？")) return;
      this.scheduleKey = key;
      await this.loadScheduleParameters();
    },
    async loadScheduleParameters() {
      const epoch = ++this.parameterEpoch;
      this.scheduleParameters = null; this.scheduleOverrides = {}; this.scheduleErrors = {}; this.scheduleDirty = false;
      if (!this.scheduleKey) return;
      this.parametersLoading = true;
      try {
        const data = await workflowApi.parameters(this.scheduleKey);
        if (epoch !== this.parameterEpoch) return;
        this.scheduleParameters = data; this.scheduleOverrides = cloneJson(data.node_runtime_params);
      } catch (error) { if (epoch === this.parameterEpoch && error.status !== 404) this.showError(error); }
      finally { if (epoch === this.parameterEpoch) this.parametersLoading = false; }
    },
    async saveScheduleParameters() {
      if (Object.values(this.scheduleErrors).some(Boolean)) throw new Error("请修正调度参数后再保存");
      const values = Object.fromEntries(Object.entries(this.scheduleOverrides).filter(([, params]) => Object.keys(params).length));
      const data = await workflowApi.saveParameters(this.scheduleKey, values);
      this.scheduleParameters = data; this.scheduleDirty = false;
      this.notice = "调度参数已保存，将用于下一次执行"; this.noticeTone = "success";
    },
    parameterDisplay(value) { return value !== null && typeof value === "object" ? JSON.stringify(value) : value === true ? "开启" : value === false ? "关闭" : String(value); },
    async deleteDraft() {
      if (!window.confirm("删除此流程？将从列表移除，历史记录仍会保留。")) return;
      await workflowApi.remove(this.session.id, this.session.revision);
      this.drafts = await workflowApi.list(); await this.newDraft(false, false);
    },
    forkDraft() {
      if (!this.applyNode()) return;
      if (!this.discardAllowed()) return;
      this.sessionMode = false; this.proposalGraph = null;
      const graph = cloneJson(this.session.displayGraph); const name = `${this.session.name} 副本`;
      this.workflowStart = null;
      globalThis.window?.history?.replaceState(null, "", "/?view=workflow-builder&new=1");
      this.session.load({ name, graph }); this.draftKey = ""; this.versionKey = ""; this.versions = [];
      this.formDirty = false; this.selectedId = ""; this.selectNode(graph.nodes[0]?.id || ""); this.syncFlow(true);
    },
    addNode(entry) {
      if (!this.editable || !this.applyNode()) return;
      const node = createWorkflowNode(entry, this.session.graph.nodes);
      const index = this.session.graph.nodes.length;
      this.session.graph.nodes.push(node);
      this.session.graph.positions[node.id] = { x: 180 + (index % 4) * 280, y: 160 + Math.floor(index / 4) * 170 };
      this.syncFlow(); this.selectNode(node.id);
    },
    duplicateNode() {
      if (!this.nodeEditable || !this.applyNode()) return;
      this.session.graph = duplicateWorkflowNode(this.session.graph, this.selectedId);
      const id = this.session.graph.nodes.at(-1).id; this.syncFlow(); this.selectNode(id);
    },
    removeSelection() {
      if (!this.applyNode()) return;
      if (this.selectedEdge !== null) this.session.graph.edges.splice(this.selectedEdge, 1);
      else if (this.selectedId) this.session.graph = deleteWorkflowNode(this.session.graph, this.selectedId);
      this.selectedId = ""; this.selectedEdge = null; this.formDirty = false; this.syncFlow();
    },
    dragged(event) {
      if (!this.editable) return;
      for (const node of event.nodes || [event.node]) this.session.graph.positions[node.id] = { x: node.position.x + 100, y: node.position.y + 45 };
    },
    connect(connection) {
      if (!this.editable || !this.applyNode()) return;
      try {
        this.session.graph = connectWorkflowPorts(this.session.graph, connection);
        this.syncFlow();
      } catch (error) { this.showError(error); }
    },
    connected(params) {
      this.connect({ source: params.source, target: params.target,
        source_port: params.sourceHandle?.startsWith("output:") ? params.sourceHandle.slice(7) : null,
        target_port: params.targetHandle?.startsWith("input:") ? params.targetHandle.slice(6) : null });
    },
    connectSelected() { this.connect({ ...this.connectForm, source_port: this.connectForm.source_port || null, target_port: this.connectForm.target_port || null, route: this.connectForm.route || null }); },
    download() {
      const url = URL.createObjectURL(new Blob([JSON.stringify(this.session.displayGraph, null, 2)], { type: "application/json" }));
      const anchor = document.createElement("a"); anchor.href = url; anchor.download = `${this.session.id || "workflow"}.json`; anchor.click(); URL.revokeObjectURL(url);
    },
  },
  template: `
    <main class="workflow-builder" :class="{'wf-session-editor':sessionMode}" :data-theme="theme">
      <header class="wf-builder-header">
        <a class="wf-icon-button" :href="sessionMode ? '/' : '/?view=workflows'" :aria-label="sessionMode ? '返回会话主页' : '返回流程列表'" :title="sessionMode ? '返回会话主页' : '返回流程列表'"><ArrowLeft :size="20" /></a>
        <h1>{{ sessionMode ? session.name : "流程编排" }}</h1><span class="wf-revision">{{ session.readonly ? 'V' + session.published.version + ' · 只读' : '草稿 · 修订 ' + session.revision }}<span v-if="pendingChanges"> · 未保存</span></span>
        <button class="theme-toggle wf-theme-toggle" type="button" :aria-pressed="theme === 'dark'" aria-label="切换浅色和深色主题" @click="$emit('toggle-theme')"><span class="theme-toggle-label">浅色</span><span class="theme-toggle-track"><span class="theme-toggle-thumb"></span></span><span class="theme-toggle-label">深色</span></button>
      </header>
      <div class="wf-builder-toolbar">
        <label v-if="!sessionMode">流程<select v-model="draftKey" :disabled="busy || loading" aria-label="流程草稿" @change="action(() => loadDraft(draftKey))"><option value="" disabled>未保存流程</option><option v-for="draft in drafts" :key="draft.id" :value="draft.id">{{ draft.name }}</option></select></label>
        <details class="wm-version"><summary>历史快照</summary><label>版本<select v-model="versionKey" :disabled="busy || !session.id || !!proposalGraph" aria-label="流程版本" @change="switchVersion"><option value="">当前草稿</option><option v-for="version in versions" :key="version.id" :value="version.id">V{{ version.version }} · {{ version.digest.slice(0,8) }}</option></select></label></details>
        <button v-if="!sessionMode" class="wf-icon-button" title="新建空白流程" aria-label="新建空白流程" :disabled="busy || loading" @click="action(() => newDraft(true,false))"><Plus :size="18" /></button>
        <button v-if="!sessionMode" class="wf-command" :disabled="busy || loading" @click="action(() => newDraft())">椭偏仪测试流程</button>
        <button v-if="!sessionMode && session.id && !readonly" class="wf-command" :disabled="busy || loading" @click="openSession">编辑会话</button>
        <WorkflowDraftAssistant v-if="!sessionMode" ref="draftAssistant" :disabled="busy || loading" @created="drafts.push($event)" />
        <button class="wf-command" :disabled="busy || loading || !!proposalGraph || !session.displayGraph.nodes.length"
          title="估算完工时间和队列影响，不保存、不运行" @click="previewSchedule"><ChartGantt :size="17" />排程预演</button>
        <button class="wf-command wf-run-button" :class="{'wf-primary':!sessionMode}" title="保存并运行当前流程" aria-label="运行当前流程" :disabled="!editable || !session.graph.nodes.length" @click="action(startTest)"><Play :size="18" />{{workflowStart?.request && !workflowStart?.result ? '确认上次运行' : '运行'}}</button>
        <button class="wf-icon-button" title="复制为新草稿" aria-label="复制为新草稿" :disabled="busy || loading || !!proposalGraph" @click="forkDraft"><Copy :size="18" /></button>
        <button class="wf-icon-button" title="删除草稿" aria-label="删除草稿" :disabled="!editable || !session.id || versions.length > 0" @click="action(deleteDraft)"><Trash2 :size="18" /></button>
        <span class="wf-toolbar-spacer"></span>
        <button class="wf-command" :class="{'wf-primary':sessionMode}" :disabled="!editable" @click="action(save)"><Save :size="17" />保存</button>
        <button class="wf-command" :disabled="!editable" @click="action(validate)"><Check :size="17" />校验</button>
        <button class="wf-command" :class="{'wf-primary':!sessionMode}" :disabled="!publishReady || !session.graph.nodes.length" @click="action(publish)"><Upload :size="17" />发布</button>
        <button class="wf-icon-button" title="导出当前流程" aria-label="导出当前流程" @click="download"><Download :size="18" /></button>
      </div>
      <Preflight v-if="preflight" :snapshot="preflight" @close="preflight = null" @select="preflight = null; selectNode($event)" />
      <div v-if="notice || errors.length || session.conflict" class="wf-notice" :class="'wf-notice-' + noticeTone" role="status">
        <strong v-if="session.conflict">保存冲突，当前编辑已保留。可导出或复制为新草稿。</strong><span>{{ notice }}</span>
        <ul v-if="errors.length"><li v-for="(error,index) in errors" :key="index">{{ error.message }}</li></ul>
      </div>
      <div class="wf-editor-layout" :class="{'wf-session-layout':sessionWorkspace}">
        <DraftSessionPanel v-if="sessionWorkspace && !loading" :key="session.id" :workflow-id="session.id"
          :empty-canvas="!session.graph.nodes.length" :snapshot="snapshot" :apply-preview="applyPreview" :disabled="busy" @preview="setPreview" />
        <aside v-else class="wf-library">
          <h2>节点</h2><button v-for="entry in types" :key="entry.type" class="wf-library-item" :disabled="!editable" @click="addNode(entry)"><Plus :size="16" /><span>{{ TYPE_LABELS[entry.type] || entry.type }}<small>{{ entry.executor_kind || '内部节点' }}</small></span></button>
          <div class="wf-library-meta"><span>{{ session.displayGraph.nodes.length }} 节点</span><span>{{ session.displayGraph.edges.length }} 连线</span></div>
        </aside>
        <section class="wf-editor-canvas" aria-label="流程画布">
          <VueFlow id="workflow-builder" v-model:nodes="flowNodes" v-model:edges="flowEdges" :min-zoom="0.01" :max-zoom="2" :delete-key-code="null" :nodes-draggable="editable" :nodes-connectable="editable" :edges-updatable="false" :elements-selectable="!proposalGraph"
            @init="initialized" @nodes-initialized="nodesInitialized" @node-click="!proposalGraph && selectNode($event.node.id)" @edge-click="!proposalGraph && selectEdge($event.edge.data.index)" @node-drag-stop="dragged" @connect="connected">
            <template #node-workflow="nodeProps"><WorkflowNode v-bind="nodeProps" /></template>
          </VueFlow>
          <p v-if="sessionWorkspace && !flowNodes.length" class="wf-empty-canvas">画布为空，可在会话中描述流程，或从节点库添加第一步。</p>
          <div class="wf-canvas-tools"><button class="wf-icon-button" title="放大" aria-label="放大" @click="flow?.zoomIn()"><ZoomIn :size="18" /></button><button class="wf-icon-button" title="缩小" aria-label="缩小" @click="flow?.zoomOut()"><ZoomOut :size="18" /></button><button class="wf-icon-button" title="适应画布" aria-label="适应画布" @click="fit"><Maximize :size="18" /></button></div>
        </section>
        <aside v-if="proposalGraph" class="wf-inspector wf-preview-details" aria-label="画布修改明细">
          <h2>待应用的修改</h2>
          <ul v-if="previewChanges.length"><li v-for="(change,i) in previewChanges" :key="i">
            <strong>{{ change.title }}</strong><dl v-if="change.edits.length" class="wf-preview-edits">
              <template v-for="edit in change.edits" :key="edit.field"><dt>{{ edit.field }}</dt><dd><del>{{ edit.before }}</del> → <ins>{{ edit.after }}</ins></dd></template>
            </dl>
          </li></ul>
          <p v-else>本次建议与当前画布一致。</p>
        </aside>
        <aside v-else class="wf-inspector">
          <details v-if="sessionWorkspace" class="wf-details wf-session-library"><summary>添加节点</summary>
            <button v-for="entry in types" :key="entry.type" class="wf-library-item" :disabled="!editable" @click="addNode(entry)"><Plus :size="15" />{{ TYPE_LABELS[entry.type] || entry.type }}</button>
          </details>
          <div class="wf-inspector-head"><h2>{{ selectedEdge !== null ? '连线' : '节点配置' }}</h2><button class="wf-icon-button" title="复制节点" aria-label="复制节点" :disabled="!nodeEditable" @click="duplicateNode"><Copy :size="16" /></button><button class="wf-icon-button" title="删除选中项" aria-label="删除选中项" :disabled="!editable || (!selectedNode && selectedEdge === null)" @click="removeSelection"><Trash2 :size="16" /></button></div>
          <label class="wf-field">流程名称<input v-model="session.name" :disabled="busy || readonly" maxlength="120" aria-label="流程名称" /></label>
          <details class="wf-details"><summary>流程高级设置</summary><label class="wf-field">消息协议<select v-model="messagingVersion" :disabled="!editable" aria-label="消息协议"><option :value="1">V1 兼容协议</option><option :value="2">V2 业务协议</option></select></label></details>
          <template v-if="selectedNode">
            <div class="wf-node-id">{{ selectedNode.id }} · {{ TYPE_LABELS[selectedNode.type] || selectedNode.type }} V{{ selectedNode.type_version }}</div>
            <fieldset :disabled="!nodeEditable">
              <label class="wf-field">节点名称<input v-model="selectedNode.label" maxlength="120" @input="syncFlow()" /></label>
              <template v-if="selectedNode.executor"><label class="wf-field">执行节点 ID<input v-model="selectedNode.executor.gateway_id" /></label><details class="wf-details"><summary>执行连接设置</summary><label class="wf-field">适配器<select v-model="selectedNode.executor.adapter_id"><option v-for="adapter in selectedType?.adapter_ids || []" :key="adapter" :value="adapter">{{ adapter }}</option></select></label></details></template>
              <NodeConfigForm :key="selectedNode.id + ':' + session.generation + ':' + readonly" :model-value="configJson" :schema="selectedType?.config_schema" :disabled="!nodeEditable" @update:model-value="configJson = $event; formDirty = true" @dirty="formDirty = true" @validity="configError = $event" />
              <p v-if="selectedNode.type === 'inference_analysis'" class="wf-hint">将上游结果连接到数据输入。模型结合运行上下文分析，自动选择图表、表格或指标；完成后在节点详情查看。</p>
              <section v-if="selectedNode.executor" class="wf-parameter-section"><h3>运行时参数</h3><p class="wf-hint">作为节点默认值；调度可单独覆盖。</p><RuntimeParameterEditor :key="selectedNode.id + ':' + session.generation + ':' + readonly" v-model="runtimeParamsDraft" :disabled="!nodeEditable" @dirty="formDirty = true" @validity="runtimeError = $event" /></section>
              <details class="wf-details"><summary>高级：端口与输入常量</summary><label class="wf-field">输入端口 JSON<textarea v-model="inputsJson" aria-label="输入端口 JSON" rows="4" @input="formDirty = true"></textarea></label><label class="wf-field">输出端口 JSON<textarea v-model="outputsJson" aria-label="输出端口 JSON" rows="4" @input="formDirty = true"></textarea></label><label class="wf-field">输入常量 JSON<textarea v-model="constantsJson" aria-label="输入常量 JSON" rows="3" @input="formDirty = true"></textarea></label></details>
              <button class="wf-command" :disabled="!formDirty" @click="applyNode"><Check :size="16" />应用配置</button>
              <details class="wf-details"><summary>重试与超时</summary><div class="wf-policy-grid"><label class="wf-field">最大尝试次数<input v-model.number="selectedNode.retry_policy.max_attempts" type="number" min="1" max="10" :disabled="selectedNode.executor?.kind === 'device'" /></label><label class="wf-field">重试延迟 / 秒<input v-model.number="selectedNode.retry_policy.delay_seconds" type="number" min="1" max="86400" /></label><label v-for="(value,key) in selectedNode.timeouts" :key="key" class="wf-field">{{ {delivery_seconds:'消息投递',acceptance_seconds:'接收确认',execution_seconds:'节点执行',validation_seconds:'结果校验'}[key] }} / 秒<input v-model.number="selectedNode.timeouts[key]" type="number" min="1" :max="key === 'execution_seconds' ? 604800 : 86400" /></label></div></details>
            </fieldset>
          </template>
          <template v-if="selectedEdge !== null"><pre>{{ JSON.stringify(session.displayGraph.edges[selectedEdge],null,2) }}</pre></template>
          <details class="wf-details"><summary>添加连线</summary><fieldset :disabled="!editable"><label class="wf-field">源节点<select v-model="connectForm.source" @change="connectForm.source_port = ''"><option value="">选择节点</option><option v-for="node in session.graph.nodes" :key="node.id" :value="node.id">{{ node.label }} · {{ node.id }}</option></select></label><label class="wf-field">输出端口<select v-model="connectForm.source_port"><option value="">控制流</option><option v-for="port in sourcePorts" :key="port" :value="port">{{ port }}</option></select></label><label class="wf-field">目标节点<select v-model="connectForm.target" @change="connectForm.target_port = ''"><option value="">选择节点</option><option v-for="node in session.graph.nodes" :key="node.id" :value="node.id">{{ node.label }} · {{ node.id }}</option></select></label><label class="wf-field">输入端口<select v-model="connectForm.target_port"><option value="">控制流</option><option v-for="port in targetPorts" :key="port" :value="port">{{ port }}</option></select></label><label class="wf-field">分支路由<input v-model="connectForm.route" /></label><button class="wf-command" @click="connectSelected"><Link :size="16" />连接</button></fieldset></details>
          <details class="wf-binding"><summary>高级：周期调度与参数覆盖</summary><label class="wf-field">调度<select :value="scheduleKey" aria-label="调度" :disabled="busy || parametersLoading" @change="selectSchedule($event.target.value)"><option value="">选择调度</option><option v-for="schedule in schedules" :key="schedule.id" :value="schedule.id">{{ schedule.name }}</option></select></label><button class="wf-command" :disabled="busy || !versionKey || !scheduleKey || parametersLoading" @click="action(bind)"><Link :size="16" />绑定所选版本</button>
            <p v-if="parametersLoading" class="wf-hint" role="status">正在读取调度参数…</p>
            <p v-else-if="scheduleKey && !scheduleParameters" class="wf-hint">先绑定已发布版本，再设置调度参数。</p>
            <template v-if="scheduleParameters"><h3>调度参数覆盖</h3><p class="wf-hint">基于已绑定版本。只修改需要覆盖的项，保存后用于下一次执行。</p>
              <details v-for="node in scheduleParameters.nodes" :key="parameterEpoch + ':' + node.id" class="wf-details wf-schedule-node"><summary>{{ node.label }}<span v-if="Object.keys(scheduleOverrides[node.id] || {}).length" class="wf-override-count">{{ Object.keys(scheduleOverrides[node.id]).length }} 项覆盖</span><span v-else class="wf-override-count">默认</span></summary>
                <RuntimeParameterEditor v-model="scheduleOverrides[node.id]" :defaults="node.defaults" override :disabled="busy" :label="node.label + ' 调度参数'" @dirty="scheduleDirty = true" @validity="scheduleErrors[node.id] = $event" />
                <details class="wf-details"><summary>实际生效值</summary><dl class="wf-effective-values"><template v-for="(value,name) in {...node.defaults,...scheduleOverrides[node.id]}" :key="name"><dt>{{ name }}</dt><dd>{{ parameterDisplay(value) }}</dd></template></dl><p v-if="!Object.keys({...node.defaults,...scheduleOverrides[node.id]}).length" class="wf-hint">未设置额外参数</p></details>
              </details>
              <button class="wf-command" :disabled="busy || !scheduleDirty || Object.values(scheduleErrors).some(Boolean)" @click="action(saveScheduleParameters)"><Save :size="16" />保存调度参数</button>
            </template>
          </details>
        </aside>
      </div>
    </main>`,
};
