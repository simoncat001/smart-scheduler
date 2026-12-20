import test from "node:test";
import assert from "node:assert/strict";

const helpers = await import("../src/workflow-api.js").catch(() => ({}));
const graph = () => ({ schema_version: 1, nodes: [{ id: "approval", type: "manual_approval", type_version: 1, label: "审批", config: {}, inputs: {}, outputs: {} }], edges: [], positions: {} });

test("memory management uses scope, displayed revision and the server-issued evidence reference", async () => {
  const calls = [];
  const api = helpers.createWorkflowApi(async (path, { method, body }) => {
    const url = new URL(path, "http://localhost");
    calls.push([method, url.pathname, Object.fromEntries(url.searchParams), body && JSON.parse(body)]);
    return Response.json({});
  });
  const scope = "execution:run-1";
  const note = "/api/v1/workflow-assistant/memories";
  const ref = "agent-memory:n1@3#checksum";
  const expiresAt = "2027-01-01T02:00:00.000Z";
  await api.assistantMemories(scope);
  await api.assistantMemories(scope, true);
  await api.reviseMemory(scope, "n1", "检查样品编号", 2);
  await api.changeMemoryLifecycle(scope, "n1", "archive", 3);
  await api.changeMemoryLifecycle(scope, "n1", "set_expiry", 4, expiresAt);
  await api.memoryAudit(scope, "n1");
  await api.memoryDetail(scope, ref, 800);
  assert.deepEqual(calls, [
    ["GET", note, { scope }, undefined],
    ["GET", note, { scope, include_inactive: "true" }, undefined],
    ["PATCH", note + "/n1", { scope }, { text: "检查样品编号", expected_revision: 2 }],
    ["POST", note + "/n1/lifecycle", { scope }, { action: "archive", expected_revision: 3 }],
    ["POST", note + "/n1/lifecycle", { scope }, { action: "set_expiry", expected_revision: 4, expires_at: expiresAt }],
    ["GET", note + "/n1/audit", { scope }, undefined],
    ["GET", note + "/detail", { scope, ref, offset: "800", max_chars: "800" }, undefined],
  ]);
});

test("HTTP 409 retains structured error status and server detail", async () => {
  const api = helpers.createWorkflowApi(async () => new Response(JSON.stringify({ detail: "revision conflict" }), { status: 409 }));
  await assert.rejects(api.save("draft-1", 2, graph()), e => e.status === 409 && e.message === "revision conflict");
});

test("revision-aware save preserves dirty graph when another editor has saved", async () => {
  const session = new helpers.WorkflowDraftSession();
  session.load({ id: "draft-1", name: "流程", revision: 2, graph: graph() });
  session.graph.nodes[0].label = "本地修改";
  const api = helpers.createWorkflowApi(async () => new Response(JSON.stringify({ detail: "stale" }), { status: 409 }));
  await assert.rejects(session.save(api));
  assert.equal(session.graph.nodes[0].label, "本地修改");
  assert.equal(session.revision, 2);
  assert.equal(session.dirty, true);
  assert.equal(session.conflict, true);
});

test("published view is separate from unsaved draft and cannot be saved over it", async () => {
  const session = new helpers.WorkflowDraftSession();
  session.load({ id: "draft-1", name: "流程", revision: 3, graph: graph() });
  session.graph.nodes[0].label = "草稿";
  const version = { id: "version-1", version: 1, graph: graph() };
  session.viewVersion(version);
  session.displayGraph.nodes[0].label = "外部修改";
  assert.equal(version.graph.nodes[0].label, "审批");
  assert.equal(session.graph.nodes[0].label, "草稿");
  await assert.rejects(session.save({}), /只读/);
  session.viewVersion(null);
  assert.equal(session.displayGraph.nodes[0].label, "草稿");
});

test("saving removes an obsolete decision reference while the historical snapshot retains it", async () => {
  const session = new helpers.WorkflowDraftSession();
  const historical = { ...graph(), decision_node_id: "removed-model" };
  session.load({ id: "draft-1", name: "流程", revision: 3, graph: historical });
  session.viewVersion({ id: "version-1", version: 1, graph: historical });
  assert.equal(session.displayGraph.decision_node_id, "removed-model");
  session.viewVersion(null);
  await session.save({ save: async (id, revision, submitted, name) => {
    assert.equal(submitted.decision_node_id, undefined);
    return { id, name, revision: revision + 1, graph: submitted };
  } });
  assert.equal(session.graph.decision_node_id, undefined);
  assert.equal(session.dirty, false);
});

test("an edit made during a save stays dirty against the persisted snapshot", async () => {
  let finish;
  const session = new helpers.WorkflowDraftSession();
  session.load({ id: "draft-1", name: "流程", revision: 3, graph: graph() });
  const saving = session.save({ save: (_id, _revision, snapshot) => new Promise(resolve => { finish = () => resolve({ id: "draft-1", name: "流程", revision: 4, graph: snapshot }); }) });
  session.graph.nodes[0].label = "保存时又修改";
  finish(); await saving;
  assert.equal(session.revision, 4);
  assert.equal(session.graph.nodes[0].label, "保存时又修改");
  assert.equal(session.dirty, true);
});

test("server sorted keys and schema defaults do not leave a successfully saved new workflow dirty", async () => {
  const session = new helpers.WorkflowDraftSession();
  const input = graph(); input.nodes[0].outputs = { result: { schema: { type: "object" } } };
  session.load({ name: "新流程", graph: input });
  const backendGraph = { decision_node_id: null, edges: [], nodes: [{
    config: {}, executor: null, id: "approval", input_values: {}, inputs: {}, label: "审批",
    outputs: { result: { default: null, required: true, schema: { type: "object" }, use_default: false } },
    retry_policy: { delay_seconds: 30, max_attempts: 1 },
    timeouts: { acceptance_seconds: 120, delivery_seconds: 60, execution_seconds: 3600, validation_seconds: 120 },
    type: "manual_approval", type_version: 1,
  }], positions: {}, schema_version: 1 };
  await session.save({ create: async () => ({ id: "draft-1", name: "新流程", revision: 1, graph: backendGraph }) });
  assert.equal(session.dirty, false);
  assert.equal(session.revision, 1);
});
