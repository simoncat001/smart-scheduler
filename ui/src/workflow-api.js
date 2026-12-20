import { cloneJson, normalizeWorkflowGraph, canonicalGraphJson } from "./workflow-graph.js";
import { createRequestId } from "./request-id.js";

export class WorkflowApiError extends Error {
  constructor(status, detail) {
    const message = typeof detail === "string" ? detail : JSON.stringify(detail);
    super(message || `请求失败：${status}`);
    this.status = status;
    this.detail = detail;
  }
}

// A stalled read must eventually release the polling slot. Writes have their own
// confirmation and idempotency rules, so never abort those on a read deadline.
const READ_TIMEOUT_MS = 60_000;

export async function requestJson(url, options = {}, fetcher = fetch) {
  const method = options.method || "GET";
  const deadline = method === "GET" && !options.signal ? new AbortController() : null;
  const timer = deadline && setTimeout(() => deadline.abort(), READ_TIMEOUT_MS);
  try {
    const response = await fetcher(url, {
      ...options, method,
      headers: { "Content-Type": "application/json", ...options.headers },
      ...(deadline && { signal: deadline.signal }),
    });
    if (!response.ok) {
      const error = await response.json().catch(() => ({}));
      throw new WorkflowApiError(response.status, error?.detail || response.statusText);
    }
    return response.status === 204 ? null : await response.json();
  } catch (error) {
    if (deadline?.signal.aborted) throw new Error("读取数据超时，请重试。");
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export function createWorkflowApi(fetcher) {
  const request = (path, method = "GET", body) => requestJson(`/api/v1${path}`, {
    method, ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  }, fetcher);
  const id = encodeURIComponent;
  return {
    types: () => request("/workflow-types"),
    businessTemplate: () => request("/workflow-templates/experiment-data"),
    ellipsometerTest: () => request("/test-flows/ellipsometer"),
    startEllipsometerTest: body => request("/test-flows/ellipsometer/runs", "POST", body),
    catalog: (limit = 50, offset = 0) => request(`/workflows?summary=true&limit=${limit}&offset=${offset}`),
    runs: (key, limit = 50, offset = 0) => request(`/workflows/${id(key)}/runs?limit=${limit}&offset=${offset}`),
    startRun: (key, body) => request(`/workflows/${id(key)}/runs`, "POST", body),
    terminationPreview: (key, run) => request(`/workflows/${id(key)}/runs/${id(run)}/termination-preview`),
    terminateRun: (key, run, body) => request(`/workflows/${id(key)}/runs/${id(run)}/terminate`, "POST", body),
    removeRun: (key, run) => request(`/workflows/${id(key)}/runs/${id(run)}`, "DELETE"),
    list: () => request("/workflows?limit=500"), read: key => request(`/workflows/${id(key)}`),
    create: (name, graph) => request("/workflows", "POST", { name, graph }),
    save: (key, revision, graph, name) => request(`/workflows/${id(key)}`, "PUT", { revision, graph, ...(name === undefined ? {} : { name }) }),
    remove: (key, revision) => request(`/workflows/${id(key)}?revision=${revision}`, "DELETE"),
    validate: (key, revision) => request(`/workflows/${id(key)}/validate`, "POST", { revision }),
    publish: (key, revision) => request(`/workflows/${id(key)}/publish`, "POST", { revision }),
    versions: key => request(`/workflows/${id(key)}/versions`),
    schedules: () => request("/schedules"),
    bind: (key, version) => request(`/schedules/${id(key)}/workflow`, "PUT", { workflow_version_id: version }),
    parameters: key => request(`/schedules/${id(key)}/workflow/parameters`),
    saveParameters: (key, values) => request(`/schedules/${id(key)}/workflow/parameters`, "PUT", { node_runtime_params: values }),
    health: () => request("/messaging/health"),
    runContext: key => request(`/executions/${id(key)}/context`),
    diagnose: (key, question, sessionId, requestId) => request(`/executions/${id(key)}/assistant/diagnose`, "POST",
      { question, ...(sessionId && { session_id: sessionId }), ...(requestId && { request_id: requestId }) }),
    proposeDraft: (prompt, sessionId, requestId, context) => request("/workflow-assistant/draft", "POST",
      { prompt, ...context, ...(sessionId && { session_id: sessionId }), ...(requestId && { request_id: requestId }) }),
    assistantSessions: scope => request(`/workflow-assistant/sessions?scope=${id(scope)}`),
    assistantSettings: () => request("/workflow-assistant/settings"),
    updateAssistantSettings: changes => request("/workflow-assistant/settings", "PUT", changes),
    assistantSession: (scope, key) => request(`/workflow-assistant/sessions/${id(key)}?scope=${id(scope)}`),
    deleteAssistantSession: (scope, key) => request(`/workflow-assistant/sessions/${id(key)}?scope=${id(scope)}`, "DELETE"),
    assistantMemories: (scope, includeInactive = false) => request(
      `/workflow-assistant/memories?scope=${id(scope)}${includeInactive ? "&include_inactive=true" : ""}`),
    remember: (scope, key, text) => request(`/workflow-assistant/sessions/${id(key)}/memories?scope=${id(scope)}`, "POST", { text }),
    reviseMemory: (scope, key, text, expectedRevision) => request(
      `/workflow-assistant/memories/${id(key)}?scope=${id(scope)}`, "PATCH", { text, expected_revision: expectedRevision }),
    changeMemoryLifecycle: (scope, key, action, expectedRevision, expiresAt = null) => request(
      `/workflow-assistant/memories/${id(key)}/lifecycle?scope=${id(scope)}`, "POST",
      { action, expected_revision: expectedRevision, ...(expiresAt !== null && { expires_at: expiresAt }) }),
    memoryAudit: (scope, key) => request(`/workflow-assistant/memories/${id(key)}/audit?scope=${id(scope)}`),
    memoryDetail: (scope, ref, offset = 0, maxChars = 800) => request(
      `/workflow-assistant/memories/detail?scope=${id(scope)}&ref=${id(ref)}&offset=${id(offset)}&max_chars=${id(maxChars)}`),
    forget: (scope, key) => request(`/workflow-assistant/memories/${id(key)}?scope=${id(scope)}`, "DELETE"),
    nodeRecord: (run, node) => request(`/executions/${id(run)}/workflow/nodes/${id(node)}`),
    operate: (key, operation) => request(`/workflow-nodes/${id(key)}/operations`, "POST", operation),
  };
}

export const workflowApi = createWorkflowApi();

export class NodeRecordSession {
  constructor() { this.epoch = 0; this.key = ''; this.detail = null; this.error = ''; this.loading = false; }
  clear() { this.epoch++; this.key = ''; this.detail = null; this.error = ''; this.loading = false; }
  async load(api, runId, nodeRunId) {
    const key = JSON.stringify([runId, nodeRunId]);
    if (this.key !== key) { this.clear(); this.key = key; }
    const epoch = ++this.epoch;
    this.loading = true; this.error = '';
    try {
      const detail = await api.nodeRecord(runId, nodeRunId);
      if (epoch !== this.epoch) return;
      if (detail.run_id !== runId || detail.node_run_id !== nodeRunId) throw Error('节点记录与当前运行不匹配');
      this.detail = detail;
    } catch (error) { if (epoch === this.epoch) this.error = error.message; }
    finally { if (epoch === this.epoch) this.loading = false; }
  }
}

export class EllipsometerTestStart {
  constructor(storage) {
    this.request = null; this.result = null; this.inflight = null; this.storageUnavailable = false;
    try {
      this.storage = storage === undefined ? globalThis.sessionStorage : storage;
      const raw = this.storage?.getItem("ellipsometer-test-start");
      if (raw) {
        const saved = JSON.parse(raw);
        if (typeof saved.request_id === "string" && typeof saved.experiment_gateway === "string" && typeof saved.parser_gateway === "string") this.request = saved;
        else throw new Error("invalid pending test request");
      }
    } catch { this.storageUnavailable = true; }
  }
  async start(api, bindings) {
    if (this.storageUnavailable) throw new Error("无法读取待确认的测试请求，请检查浏览器存储");
    const ordered = value => Array.isArray(value) ? value.map(ordered) : value && typeof value === "object"
      ? Object.fromEntries(Object.keys(value).sort().map(key => [key, ordered(value[key])])) : value;
    const parameters = value => JSON.stringify(ordered(value || {}));
    const graphSnapshot = graph => graph ? canonicalGraphJson({ ...normalizeWorkflowGraph(graph), positions: {} }) : "";
    const expectedGraph = this.request?.graph || this.legacyGraph;
    if (this.request && (this.request.experiment_gateway !== bindings.experiment_gateway || this.request.parser_gateway !== bindings.parser_gateway || parameters(this.request.node_runtime_params) !== parameters(bindings.node_runtime_params) ||
      (bindings.graph && (!expectedGraph || graphSnapshot(expectedGraph) !== graphSnapshot(bindings.graph))))) throw new Error("上一次启动尚未确认，不能更换执行端绑定、节点名称或运行参数");
    if (this.result) return this.result;
    if (!this.request) this.request = Object.freeze({ request_id: createRequestId(), experiment_gateway: bindings.experiment_gateway, parser_gateway: bindings.parser_gateway,
      ...(bindings.node_runtime_params ? { node_runtime_params: cloneJson(bindings.node_runtime_params) } : {}),
      ...(bindings.graph ? { graph: cloneJson(bindings.graph) } : {}) });
    this.storage?.setItem("ellipsometer-test-start", JSON.stringify(this.request));
    if (!this.inflight) {
      this.inflight = api.startEllipsometerTest(this.request).then(result => {
        this.result = result; this.storage?.removeItem("ellipsometer-test-start"); return result;
      }).finally(() => { this.inflight = null; });
    }
    return this.inflight;
  }
}

export class WorkflowDraftSession {
  constructor() {
    this.id = ""; this.name = "新流程"; this.revision = 0;
    this.graph = normalizeWorkflowGraph(); this.savedJson = ""; this.savedName = this.name;
    this.published = null; this.conflict = false; this.generation = 0;
  }
  get dirty() { return this.name !== this.savedName || canonicalGraphJson(this.graph) !== this.savedJson; }
  get readonly() { return Boolean(this.published); }
  get displayGraph() { return this.published?.graph || this.graph; }
  load(draft) {
    this.generation += 1;
    this.id = draft.id || ""; this.name = draft.name; this.revision = draft.revision || 0;
    this.graph = normalizeWorkflowGraph(draft.graph); this.savedJson = this.id ? canonicalGraphJson(this.graph) : "";
    this.savedName = this.name; this.published = null; this.conflict = false;
  }
  viewVersion(version) { this.published = version ? { ...cloneJson(version), graph: normalizeWorkflowGraph(version.graph) } : null; }
  async save(api) {
    if (this.readonly) throw new Error("发布版本只读，请切回草稿");
    const graph = cloneJson(this.graph); const generation = this.generation;
    const snapshot = canonicalGraphJson(graph);
    delete graph.decision_node_id;
    try {
      const saved = this.id ? await api.save(this.id, this.revision, graph, this.name) : await api.create(this.name, graph);
      if (generation !== this.generation) return saved;
      this.id = saved.id; this.revision = saved.revision; this.name = saved.name;
      if (canonicalGraphJson(this.graph) === snapshot) this.graph = normalizeWorkflowGraph(saved.graph);
      this.savedName = saved.name; this.savedJson = canonicalGraphJson(saved.graph); this.conflict = false;
      return saved;
    } catch (error) {
      if (error.status === 409 && generation === this.generation) this.conflict = true;
      throw error;
    }
  }
}

export class WorkflowRunStart {
  constructor(workflowId, storage) {
    this.workflowId = workflowId; this.request = null; this.result = null; this.inflight = null;
    this.key = "workflow-run-start:" + workflowId;
    try {
      this.storage = storage === undefined ? globalThis.sessionStorage : storage;
      const raw = this.storage?.getItem(this.key);
      if (raw) {
        const request = JSON.parse(raw);
        if (!request.request_id || !Number.isInteger(request.revision) || request.revision < 1) throw Error("invalid request");
        this.request = request;
      }
    } catch { this.storageUnavailable = true; }
  }
  async start(api, values) {
    if (this.storageUnavailable) throw Error("浏览器无法保存运行请求，请启用会话存储后再运行");
    if (this.request && JSON.stringify({revision:this.request.revision,node_runtime_params:this.request.node_runtime_params || {}}) !== JSON.stringify({revision:values.revision,node_runtime_params:values.node_runtime_params || {}})) throw Error("上次运行未确认，请先确认上次运行，再启动新的实例");
    if (!this.request) {
      this.result = null;
      this.request = {request_id:createRequestId(), revision:values.revision, node_runtime_params:cloneJson(values.node_runtime_params || {})};
      try { this.storage?.setItem(this.key, JSON.stringify(this.request)); }
      catch { this.request = null; throw Error("无法保存运行请求，请检查浏览器会话存储"); }
    }
    return this.retry(api);
  }
  async retry(api) {
    if (this.result) return this.result;
    if (!this.request) throw Error("没有待确认的运行请求");
    if (this.inflight) return this.inflight;
    this.inflight = api.startRun(this.workflowId, cloneJson(this.request)).then(result => {
      this.result = result;
      this.request = null;
      try { this.storage?.removeItem(this.key); } catch {}
      return result;
    }).catch(error => {
      // The server rejected before committing: allow a corrected save/start.
      if ([400,404,409,422].includes(error.status)) {
        this.request = null;
        try { this.storage?.removeItem(this.key); } catch { this.storageUnavailable = true; }
      }
      throw error;
    }).finally(() => { this.inflight = null; });
    return this.inflight;
  }
}

// Freeze confirmed impact across response loss and browser reload.
export class WorkflowTermination {
  constructor(workflowId, runId = '', storage) {
    this.workflowId = workflowId; this.runId = runId;
    this.request = null; this.result = null; this.inflight = null;
    this.key = 'workflow-run-termination:' + workflowId;
    try {
      this.storage = storage === undefined ? globalThis.sessionStorage : storage;
      const raw = this.storage?.getItem(this.key);
      if (raw) {
        const saved = JSON.parse(raw), request = saved.request;
        if (typeof saved.run_id !== 'string' || !saved.run_id || !request ||
            typeof request.request_id !== 'string' || !request.request_id.trim() ||
            !/^[a-f0-9]{64}$/.test(request.confirmation_token) || typeof request.acknowledge_dispatched !== 'boolean') throw Error('invalid pending termination');
        if (runId && runId !== saved.run_id) throw Error('another pending termination');
        this.runId = saved.run_id; this.request = Object.freeze(request);
      }
    } catch { this.storageUnavailable = true; }
  }
  async confirm(api, token, acknowledge) {
    if (this.result) return this.result;
    if (this.storageUnavailable) throw Error('无法读取上次清理请求，请检查浏览器存储');
    if (this.request && (this.request.confirmation_token !== token || this.request.acknowledge_dispatched !== acknowledge)) throw Error('请先确认上次清理操作的结果');
    if (!this.request) this.request = Object.freeze({request_id:createRequestId(),confirmation_token:token,acknowledge_dispatched:acknowledge});
    return this.retry(api);
  }
  async retry(api) {
    if (this.result) return this.result;
    if (this.storageUnavailable || !this.request || !this.runId) throw Error('无法读取待确认的清理请求');
    // A storage error must prevent submission, not lose the retry identity.
    this.storage?.setItem(this.key, JSON.stringify({run_id:this.runId,request:this.request}));
    if (!this.inflight) this.inflight = api.terminateRun(this.workflowId,this.runId,this.request).then(result=>{
      this.result = result; this.storage?.removeItem(this.key); this.request = null; return result;
    }).catch(error=>{
      if ([400,404,409,422].includes(error.status)) {
        this.request = null; this.storage?.removeItem(this.key);
      }
      throw error;
    }).finally(()=>{ this.inflight = null; });
    return this.inflight;
  }
}
