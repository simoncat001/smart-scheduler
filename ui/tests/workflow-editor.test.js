import test from "node:test";
import assert from "node:assert/strict";
import WorkflowBuilder from "../src/components/workflow-builder.js";

function editor(configJson) {
  const state = WorkflowBuilder.data();
  Object.assign(state, WorkflowBuilder.methods);
  Object.defineProperty(state, "readonly", { get: () => state.session.readonly });
  Object.defineProperty(state, "selectedNode", { get: () => state.session.graph.nodes.find(node => node.id === state.selectedId) });
  state.session.load({ id: "draft-1", name: "流程", revision: 1, graph: { nodes: [{ id: "node-a", label: "A", type: "data_upload", config: { instrument_code: "xrd" }, inputs: {}, outputs: {} }], edges: [] } });
  state.selectedId = "node-a"; state.configJson = configJson; state.formDirty = true;
  return state;
}

test("edge selection applies pending node JSON rather than discarding its buffers", () => {
  const state = editor('{"instrument_code":"eds"}');
  state.selectEdge(0);
  assert.equal(state.session.graph.nodes[0].config.instrument_code, "eds");
  assert.equal(state.selectedEdge, 0);
  assert.equal(state.formDirty, false);
});

test("invalid pending JSON blocks edge selection and keeps the node selected", () => {
  const state = editor("{");
  state.selectEdge(0);
  assert.equal(state.selectedId, "node-a");
  assert.equal(state.selectedEdge, null);
  assert.equal(state.formDirty, true);
  assert.ok(state.notice);
});

test("node initialization before viewport readiness preserves the pending fit intent", () => {
  const state = editor("{}");
  state.needsFit = true;
  state.nodesInitialized();
  assert.equal(state.needsFit, true);
});

test("protocol edits affect drafts only and untouched v2 stays clean", () => {
  const state = editor("{}");
  state.session.load({ id: "draft-2", name: "业务", revision: 1, graph: { messaging_version: 2, nodes: [], edges: [] } });
  assert.equal(state.session.dirty, false);
  assert.equal(WorkflowBuilder.computed.messagingVersion.get.call(state), 2);
  WorkflowBuilder.computed.messagingVersion.set.call(state, 1);
  assert.equal(state.session.graph.messaging_version, 1);
  state.session.viewVersion({ id: "version-2", graph: { messaging_version: 2, nodes: [], edges: [] } });
  WorkflowBuilder.computed.messagingVersion.set.call(state, 1);
  assert.equal(WorkflowBuilder.computed.messagingVersion.get.call(state), 2);
  assert.equal(state.session.graph.messaging_version, 1);
});

test("session preview uses pending manual edits and applies only to the current local draft", () => {
  const state = editor('{"instrument_code":"eds"}');
  state.loading = false;
  const base = state.snapshot();
  const graph = structuredClone(base.graph);
  graph.nodes[0].label = "检查结果";
  state.setPreview(graph);
  assert.equal(state.session.graph.nodes[0].label, "A");
  assert.equal(state.flowNodes[0].data.change, "修改");
  state.applyPreview({base, graph});
  assert.equal(state.session.graph.nodes[0].label, "检查结果");
  assert.equal(state.session.graph.nodes[0].config.instrument_code, "eds");
  assert.equal(state.session.id, "draft-1");
  assert.equal(state.session.revision, 1);
  assert.ok(state.session.dirty);
  assert.equal(state.flowNodes[0].data.change, undefined);
});

test("applying a stale preview keeps newer edits and rejects mismatched drafts and revisions", () => {
  const state = editor("{}");
  state.loading = false;
  const base = state.snapshot();
  const graph = structuredClone(base.graph);
  state.session.graph.nodes[0].label = "手动改名";
  assert.throws(() => state.applyPreview({ base, graph }));
  assert.equal(state.session.graph.nodes[0].label, "手动改名");
  for (const stale of [{...state.snapshot(), workflowId:"other"}, {...state.snapshot(), revision:0}]) {
    assert.throws(() => state.applyPreview({base:stale,graph}));
  }
  state.configJson = "{"; state.formDirty = true;
  assert.throws(() => state.snapshot());
});
