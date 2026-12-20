import test from "node:test";
import assert from "node:assert/strict";
import { normalizeWorkflowGraph } from "../src/workflow-graph.js";
import { runtimeToMonitor, availableNodeOperations } from "../src/workflow-monitor.js";
import * as apiHelpers from "../src/workflow-api.js";
import * as graphHelpers from "../src/workflow-graph.js";
import WorkflowBuilder from "../src/components/workflow-builder.js";
import DynamicFlowPanel from "../src/components/dynamic-flow-panel.js";
import { webcrypto } from "node:crypto";

function graph() {
  return { messaging_version: 2, nodes: [
    { id: "experiment", type: "instrument_task", label: "椭偏仪实验执行", completion_policy: "collection", config: { instrument_code: "ellipsometer" }, inputs: {}, outputs: { package: { schema: { type: "object" } } }, executor: { kind: "device", gateway_id: "ellipsometer-01", adapter_id: "kafka_gateway" } },
    { id: "parse", type: "data_parse", label: "椭偏仪数据解析", completion_policy: "collection", config: { parser_id: "ellipsometer" }, inputs: { package: { schema: { type: "object" } } }, outputs: { result: { schema: { type: "object" } } }, executor: { kind: "compute", gateway_id: "ellipsometer-parser-01", adapter_id: "kafka_gateway" } },
  ], edges: [{ source: "experiment", target: "parse", source_port: "package", target_port: "package" }] };
}

test("collection policy roundtrip and collecting/current state with cancel control", () => {
  const input = graph();
  assert.equal(normalizeWorkflowGraph(input).nodes[0].completion_policy, "collection");
  const runtime = { run_id: "run", workflow_version_id: "version", graph: input,
    nodes: [{ node_id: "experiment", status: "collecting", attempt: 1 }, { node_id: "parse", status: "waiting_dependencies" }] };
  const monitor = runtimeToMonitor(runtime);
  assert.equal(monitor.nodes[0].status, "current");
  assert.equal(monitor.nodes[0].statusLabel, "数据采集中");
  assert.equal(monitor.nodes[1].statusLabel, "待解析开始");
  assert.deepEqual(availableNodeOperations(monitor.nodes[0]), ["cancel"]);
  runtime.nodes[0].status = "running";
  assert.equal(runtimeToMonitor(runtime).nodes[0].statusLabel, "实验进行中");
});

test("test bindings allow gateway/position edits but refuse altered execution structure", () => {
  const fixed = graph(); const input = structuredClone(fixed);
  input.nodes[0].executor.gateway_id = "device-02";
  input.positions = { experiment: { x: 400, y: 300 } };
  assert.deepEqual(graphHelpers.ellipsometerBindings(input, fixed), { experiment_gateway: "device-02", parser_gateway: "ellipsometer-parser-01" });
  input.nodes[1].config.parser_id = "manage_db";
  assert.equal(graphHelpers.ellipsometerBindings(input, fixed), null);
});

test("Run accepts edited component settings and timeouts without changing its fixed topology", () => {
  const fixed = graph(); const input = normalizeWorkflowGraph(fixed);
  input.nodes[0].config.component_id = "ellipsometer-custom";
  input.nodes[0].timeouts.execution_seconds = 7200;
  assert.ok(graphHelpers.ellipsometerBindings(input, fixed));
});

test("uncertain test start reuses frozen request ID and binds only one resulting run", async () => {
  const starter = new apiHelpers.EllipsometerTestStart();
  const seen = []; let failing = true;
  const api = { startEllipsometerTest: async request => { seen.push(structuredClone(request)); if (failing) throw new Error("network failure"); return { run_id: "run-1" }; } };
  const bindings = { experiment_gateway: "ellipsometer-01", parser_gateway: "ellipsometer-parser-01" };
  await assert.rejects(starter.start(api, bindings), /network/);
  assert.equal(seen.length, 1);
  await assert.rejects(starter.start(api, { ...bindings, parser_gateway: "different" }), /未确认|绑定/);
  failing = false;
  assert.equal((await starter.start(api, bindings)).run_id, "run-1");
  assert.deepEqual(seen[0], seen[1]);
  assert.equal((await starter.start(api, bindings)).run_id, "run-1");
  assert.equal(seen.length, 2);
});

test("ellipsometer endpoints are read-only GET and explicit POST with original request", async () => {
  const calls = [];
  const api = apiHelpers.createWorkflowApi(async (url, options) => {
    calls.push({ url, ...options }); return new Response(JSON.stringify({ graph: graph(), run_id: "run" }), { status: 200 });
  });
  await api.ellipsometerTest();
  assert.equal(calls.length, 1); assert.equal(calls[0].method, "GET");
  await api.startEllipsometerTest({ request_id: "original" });
  assert.equal(calls[1].url, "/api/v1/test-flows/ellipsometer/runs");
  assert.equal(JSON.parse(calls[1].body).request_id, "original");
});

test("loading the fixed flow restores custom pending bindings after reload", async () => {
  const state = WorkflowBuilder.data(); Object.assign(state, WorkflowBuilder.methods);
  Object.defineProperty(state, "selectedNode", { get: () => state.session.displayGraph.nodes.find(node => node.id === state.selectedId) });
  state.testStart.request = { request_id: "pending-original", experiment_gateway: "device-custom", parser_gateway: "parser-custom" };
  const original = apiHelpers.workflowApi.ellipsometerTest;
  apiHelpers.workflowApi.ellipsometerTest = async () => ({ name: "椭偏仪测试", graph: graph() });
  try {
    await state.newDraft(false);
    assert.equal(state.session.graph.nodes[0].executor.gateway_id, "device-custom");
    assert.equal(state.session.graph.nodes[1].executor.gateway_id, "parser-custom");
    assert.equal(state.testStart.request.request_id, "pending-original");
    assert.deepEqual(graphHelpers.ellipsometerBindings(state.session.graph, state.testGraph), { experiment_gateway: "device-custom", parser_gateway: "parser-custom" });
  } finally { apiHelpers.workflowApi.ellipsometerTest = original; }
});

function withoutRandomUUID(t) {
  const original = Object.getOwnPropertyDescriptor(globalThis, "crypto");
  Object.defineProperty(globalThis, "crypto", { configurable: true, value: {
    getRandomValues: webcrypto.getRandomValues.bind(webcrypto),
  } });
  t.after(() => Object.defineProperty(globalThis, "crypto", original));
}

test("one-shot flow accepts node parameters and retry cannot replace the frozen parameters", async () => {
  const fixed = graph(); const input = structuredClone(fixed);
  input.nodes[0].runtime_params = { angle: 70 };
  const bindings = graphHelpers.ellipsometerBindings(input, fixed);
  assert.deepEqual(bindings?.node_runtime_params, { experiment: { angle: 70 } });
  const starter = new apiHelpers.EllipsometerTestStart(null);
  const seen = [];
  const api = { startEllipsometerTest: async request => { seen.push(structuredClone(request)); throw new Error("response lost"); } };
  await assert.rejects(starter.start(api, bindings), /response lost/);
  bindings.node_runtime_params.experiment.angle = 80;
  await assert.rejects(starter.start(api, bindings), /未确认/);
  assert.equal(seen[0].node_runtime_params.experiment.angle, 70);
  assert.equal(seen.length, 1);
});

test("Run applies pending edits and sends the current graph instead of rebuilding the template", async () => {
  const state = WorkflowBuilder.data(); Object.assign(state, WorkflowBuilder.methods);
  state.session.load({ name: "编辑后运行", graph: graph() }); state.testGraph = graph();
  Object.defineProperties(state, {
    selectedNode: { get: () => state.session.displayGraph.nodes.find(node => node.id === state.selectedId) },
    readonly: { get: () => state.session.readonly },
    testBindings: { get: () => WorkflowBuilder.computed.testBindings.call(state) },
  });
  state.syncFlow = () => {};
  state.selectNode("experiment");
  state.selectedNode.label = "本轮角度扫描";
  state.runtimeParamsDraft = { angle: 73, enabled: false }; state.formDirty = true;
  const requests = []; const navigations = []; const api = apiHelpers.workflowApi;
  const original = { create:api.create, list:api.list, startRun:api.startRun };
  const originalWindow = globalThis.window; const originalLocation = globalThis.location; const originalHistory = globalThis.history;
  globalThis.window = { location:{assign:url=>navigations.push(url)} }; globalThis.location = globalThis.window.location;
  globalThis.history = {replaceState:()=>{}};
  api.create = async (name, graph) => { requests.push(structuredClone(graph)); return {id:'flow-1',revision:1,name,graph}; };
  api.list = async () => [];
  api.startRun = async (id,body) => { assert.equal(id,'flow-1'); assert.equal(body.revision,1); return {run_id:'edited-run'}; };
  try {
    assert.ok(state.testBindings, "pending form edits must not disable Run");
    await state.startTest();
    assert.equal(requests[0].nodes[0].label, "本轮角度扫描");
    assert.deepEqual(requests[0].nodes[0].runtime_params, { angle: 73, enabled: false });
    assert.equal(state.formDirty, false);
    assert.deepEqual(navigations, ["/?workflow_id=flow-1&run_id=edited-run"]);
  } finally { Object.assign(api,original); globalThis.window=originalWindow; globalThis.location=originalLocation; globalThis.history=originalHistory; }
});

test("ambiguous Run freezes the full edited graph and rejects renamed-node retries", async () => {
  const starter = new apiHelpers.EllipsometerTestStart(null);
  const bindings = { experiment_gateway: "ellipsometer-01", parser_gateway: "ellipsometer-parser-01", graph: graph() };
  bindings.graph.nodes[0].label = "本轮角度扫描";
  bindings.graph.nodes[0].runtime_params = { angle: 73 };
  const seen = [];
  const api = { startEllipsometerTest: async request => { seen.push(structuredClone(request)); throw new Error("response lost"); } };
  await assert.rejects(starter.start(api, bindings), /response lost/);
  assert.equal(seen[0].graph.nodes[0].label, "本轮角度扫描");
  bindings.graph.nodes[0].label = "新名称";
  await assert.rejects(starter.start(api, bindings), /未确认/);
  assert.equal(seen.length, 1);
});

test("pending edited Run restores its names and parameters on reload", async () => {
  const state = WorkflowBuilder.data(); Object.assign(state, WorkflowBuilder.methods);
  Object.defineProperty(state, "selectedNode", { get: () => state.session.displayGraph.nodes.find(node => node.id === state.selectedId) });
  const pending = graph(); pending.nodes[0].label = "本轮角度扫描"; pending.nodes[0].runtime_params = { angle: 73 };
  state.testStart.request = { request_id: "pending-edited", experiment_gateway: "ellipsometer-01", parser_gateway: "ellipsometer-parser-01", graph: pending };
  const original = apiHelpers.workflowApi.ellipsometerTest;
  apiHelpers.workflowApi.ellipsometerTest = async () => ({ name: "椭偏仪测试", graph: graph() });
  try {
    await state.newDraft(false);
    assert.equal(state.session.graph.nodes[0].label, "本轮角度扫描");
    assert.deepEqual(state.session.graph.nodes[0].runtime_params, { angle: 73 });
  } finally { apiHelpers.workflowApi.ellipsometerTest = original; }
});

test("restored legacy pending Run retries its original graph-free request", async () => {
  const state = WorkflowBuilder.data(); Object.assign(state, WorkflowBuilder.methods);
  Object.defineProperty(state, "selectedNode", { get: () => state.session.displayGraph.nodes.find(node => node.id === state.selectedId) });
  const originalRequest = { request_id: "legacy-pending", experiment_gateway: "device-custom", parser_gateway: "parser-custom" };
  state.testStart.request = structuredClone(originalRequest);
  const original = apiHelpers.workflowApi.ellipsometerTest;
  apiHelpers.workflowApi.ellipsometerTest = async () => ({ name: "椭偏仪测试", graph: graph() });
  try {
    await state.newDraft(false);
    const bindings = graphHelpers.ellipsometerBindings(state.session.graph, state.testGraph);
    const posted = [];
    await state.testStart.start({ startEllipsometerTest: async request => { posted.push(structuredClone(request)); return { run_id: "old-run" }; } }, { ...bindings, graph: state.session.graph });
    assert.deepEqual(posted, [originalRequest]);
    assert.equal("graph" in posted[0], false);
  } finally { apiHelpers.workflowApi.ellipsometerTest = original; }
});

test("reordered nested parameter keys reuse the original ambiguous start request", async () => {
  const starter = new apiHelpers.EllipsometerTestStart(null);
  const bindings = { experiment_gateway: "device", parser_gateway: "parser", node_runtime_params: { experiment: { scan: { min: 1, max: 5 } } } };
  const seen = [];
  const api = { startEllipsometerTest: async request => { seen.push(structuredClone(request)); if (seen.length === 1) throw new Error("response lost"); return { run_id: "same-run" }; } };
  await assert.rejects(starter.start(api, bindings), /response lost/);
  bindings.node_runtime_params.experiment.scan = { max: 5, min: 1 };
  assert.equal((await starter.start(api, bindings)).run_id, "same-run");
  assert.deepEqual(seen[0], seen[1]);
});

test("LAN HTTP start reaches the API and preserves its request ID across a failed response and reload", async t => {
  withoutRandomUUID(t);
  const saved = new Map();
  const storage = { getItem: key => saved.get(key), setItem: (key, value) => saved.set(key, value), removeItem: key => saved.delete(key) };
  const seen = [];
  const api = { startEllipsometerTest: async request => {
    seen.push(structuredClone(request));
    if (seen.length === 1) throw new Error("response lost");
    return { run_id: "real-run" };
  } };
  const bindings = { experiment_gateway: "ellipsometer-01", parser_gateway: "ellipsometer-parser-01" };
  await assert.rejects(new apiHelpers.EllipsometerTestStart(storage).start(api, bindings), /response lost/);
  assert.match(seen[0].request_id, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  const restored = new apiHelpers.EllipsometerTestStart(storage);
  assert.deepEqual(await restored.start(api, bindings), { run_id: "real-run" });
  assert.deepEqual(seen[0], seen[1]);
  assert.equal(saved.size, 0);
  await restored.start(api, bindings);
  assert.equal(seen.length, 2);
});

test("LAN HTTP cancellation reaches the API and reuses its request ID after a failed response", async t => {
  withoutRandomUUID(t);
  const state = { ...DynamicFlowPanel.data(), selectedNode: { nodeRunId: "node-run", attempt: 1 },
    actor: "operator", reason: "stop", $emit() {} };
  const seen = [];
  const original = apiHelpers.workflowApi.operate;
  apiHelpers.workflowApi.operate = async (node, request) => {
    seen.push({ node, request: structuredClone(request) });
    if (seen.length === 1) throw new Error("response lost");
  };
  t.after(() => { apiHelpers.workflowApi.operate = original; });
  await DynamicFlowPanel.methods.operate.call(state, "cancel");
  assert.equal(state.error, "response lost");
  assert.match(seen[0].request.request_id, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  await DynamicFlowPanel.methods.operate.call(state, "cancel");
  assert.deepEqual(seen[0], seen[1]);
  assert.equal(state.error, "操作已记录，等待状态同步");
});
