import test from "node:test";
import assert from "node:assert/strict";

const helpers = await import("../src/workflow-graph.js").catch(() => ({}));
const port = { schema: { type: "object" }, required: true };
const graph = () => ({ schema_version: 1, nodes: [
  { id: "xrd-a", type: "data_upload", type_version: 1, label: "XRD A", config: {}, inputs: {}, outputs: { result: port } },
  { id: "xrd-b", type: "data_upload", type_version: 1, label: "XRD B", config: {}, inputs: { sample: port }, outputs: {} },
], edges: [{ source: "xrd-a", target: "xrd-b", source_port: "result", target_port: "sample" }],
positions: { "xrd-a": { x: 104, y: 320 }, "xrd-b": { x: 576, y: 180 } }, decision_node_id: null });

test("business protocol survives normalization and copying, invalid versions are reported", () => {
  assert.equal(helpers.normalizeWorkflowGraph(graph()).messaging_version, 1);
  const input = { ...graph(), messaging_version: 2 };
  assert.equal(helpers.normalizeWorkflowGraph(input).messaging_version, 2);
  assert.equal(helpers.duplicateWorkflowNode(input, "xrd-a").messaging_version, 2);
  for (const version of [0, 3, "2", true, null]) {
    assert.ok(helpers.validateEditorGraph({ ...input, messaging_version: version }).some(e => e.code === "messaging_version"));
  }
});

test("collector has declared package ports and configured source without resource binding", () => {
  const node = helpers.createWorkflowNode({ type: "data_collect", type_version: 1, executor_kind: "device", adapter_ids: ["simulator", "kafka_gateway"] }, []);
  assert.equal(node.executor.gateway_id, "collector-01");
  assert.equal(node.executor.adapter_id, "kafka_gateway");
  assert.equal(node.config.source_kind, "artifact");
  assert.ok(node.inputs.experiment.schema);
  assert.ok(node.outputs.package.schema);
  assert.ok(helpers.validateEditorGraph({ nodes: [node] }).some(e => e.code === "collection_protocol"));
});

test("normalization preserves instance IDs, port schemas and default positions without mutating input", () => {
  const input = graph();
  const normalized = helpers.normalizeWorkflowGraph(input);
  assert.deepEqual(normalized.positions, input.positions);
  assert.equal(normalized.nodes[1].id, "xrd-b");
  normalized.nodes[0].outputs.result.schema.type = "string";
  assert.equal(input.nodes[0].outputs.result.schema.type, "object");
});

test("duplicate IDs are reported instead of silently merging two instances", () => {
  const input = graph(); input.nodes[1].id = "xrd-a";
  assert.ok(helpers.validateEditorGraph(input).some(e => e.code === "duplicate_node"));
});

test("dangling endpoints and unknown typed ports are rejected", () => {
  const input = graph(); input.edges[0].target_port = "missing";
  assert.ok(helpers.validateEditorGraph(input).some(e => e.code === "unknown_port"));
  input.edges[0].target = "deleted";
  assert.ok(helpers.validateEditorGraph(input).some(e => e.code === "unknown_node"));
});

test("deleting a retired node leaves a valid graph and removes its links and designation", () => {
  const input = graph(); input.nodes[1].type = "model_inference"; input.decision_node_id = "xrd-b";
  assert.ok(helpers.validateEditorGraph(input).some(error => error.code === "retired_node"));
  const result = helpers.deleteWorkflowNode(input, "xrd-b");
  assert.deepEqual(result.nodes.map(n => n.id), ["xrd-a"]);
  assert.deepEqual(result.edges, []);
  assert.deepEqual(result.positions, { "xrd-a": { x: 104, y: 320 } });
  assert.equal(result.decision_node_id, undefined);
  assert.deepEqual(helpers.validateEditorGraph(result), []);
  assert.equal(input.nodes.length, 2);
});

test("duplication makes a stable unique instance with independent config and no inherited connections", () => {
  const input = graph(); input.nodes[0].config = { instrument_code: "xrd" };
  const result = helpers.duplicateWorkflowNode(input, "xrd-a");
  assert.equal(result.nodes.length, 3);
  assert.equal(result.nodes[2].id, "xrd-a_copy");
  assert.equal(result.edges.length, 1);
  result.nodes[2].config.instrument_code = "eds";
  assert.equal(input.nodes[0].config.instrument_code, "xrd");
  assert.equal(helpers.duplicateWorkflowNode(result, "xrd-a").nodes[3].id, "xrd-a_copy_2");
});

test("typed connections reject mixed control/data handles and multiple input writers", () => {
  const input = graph(); input.edges = [];
  assert.throws(() => helpers.connectWorkflowPorts(input, { source: "xrd-a", target: "xrd-b", source_port: "result" }), /端口/);
  const linked = helpers.connectWorkflowPorts(input, graph().edges[0]);
  assert.equal(linked.edges.length, 1);
  assert.throws(() => helpers.connectWorkflowPorts(linked, graph().edges[0]), /重复|输入/);
});

test("flow mapping preserves backend center positions and separates control handles from typed ports", () => {
  const result = helpers.toFlowGraph(graph());
  assert.deepEqual(result.nodes[0].position, { x: 4, y: 275 });
  assert.equal(result.edges[0].sourceHandle, "output:result");
  assert.equal(result.edges[0].targetHandle, "input:sample");
});

test("new device instances use gateway/adapter binding without resource registration or device retries", () => {
  const node = helpers.createWorkflowNode({ type: "data_upload", type_version: 1, executor_kind: "device", adapter_ids: ["simulator", "kafka_gateway"] }, []);
  assert.equal(node.id, "data_upload");
  assert.equal(node.executor.kind, "device");
  assert.equal(node.retry_policy.max_attempts, 1);
  assert.equal(node.executor.resource_id, undefined);
});

test("malformed port definitions report errors instead of crashing local validation", () => {
  const input = graph(); input.nodes[1].inputs.sample = 7;
  assert.ok(helpers.validateEditorGraph(input).some(error => error.code === "port"));
});

test("assistant preview highlights changed nodes and rewired edges while leaving the draft intact", () => {
  const base = { nodes: ["xrd", "approve"].map(id => ({ id, type: "manual_approval", label: id })),
    edges: [{ source: "xrd", target: "approve" }] };
  const next = { nodes: [{ ...base.nodes[0], label: "XRD" }, { id: "eds", type: "manual_approval", label: "EDS" }],
    edges: [{ source: "xrd", target: "eds" }] };
  const preview = helpers.previewFlowGraph(base, next);
  assert.deepEqual(preview.nodes.map(n => [n.id, n.data.change]), [["xrd", "修改"], ["eds", "新增"], ["approve", "移除"]]);
  assert.deepEqual(preview.edges.map(e => e.data.change), ["新增", "移除"]);
  assert.equal(base.nodes[0].label, "xrd");
  assert.deepEqual(preview.nodes[0].data.edits, [{field:"节点名称", before:"xrd", after:"XRD"}]);
});

test("removed data connections keep their original handles in the preview", () => {
  const base = graph();
  const after = structuredClone(base);
  after.edges = [];
  delete after.nodes[1].inputs.sample;
  const preview = helpers.previewFlowGraph(base, after);
  assert.ok(preview.nodes[1].data.previewInputs.sample);
  assert.equal(preview.nodes[1].data.definition.inputs.sample, undefined);
  assert.equal(preview.edges[0].targetHandle, "input:sample");
});


test("preview exposes only the modified nested parameter and distinguishes missing values", () => {
  const base = graph();
  const next = structuredClone(base);
  next.nodes[0].runtime_params = {power: 0};
  const preview = helpers.previewFlowGraph(base, next);
  assert.deepEqual(preview.nodes[0].data.edits, [{field:"运行参数.power", before:"未设置", after:"0"}]);
});
