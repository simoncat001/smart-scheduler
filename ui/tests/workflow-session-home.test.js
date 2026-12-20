import test from "node:test";
import assert from "node:assert/strict";
import SessionHome from "../src/components/workflow-session-home.js";
import appOptions from "../src/app-options.js";
import { workflowApi } from "../src/workflow-api.js";

function home() { return { ...SessionHome.data(), ...SessionHome.methods }; }

test("home requests only the six recent workflow summaries", async t => {
  const rows = [{ id: "recent", updated_at: "2026-11-25T00:00:00Z" }];
  const list = t.mock.method(workflowApi, "catalog", async () => rows);
  const vm = home();
  await vm.loadRecent();
  assert.deepEqual(list.mock.calls[0].arguments, [6, 0]);
  assert.equal(vm.rows, rows);
});

test("home, catalog, and legacy run links select distinct modes", t => {
  const window = { location: { search: "" }, localStorage: { getItem: () => null } };
  t.mock.method(globalThis, "setInterval", () => assert.fail("home started polling"));
  t.after(() => { delete globalThis.window; });
  globalThis.window = window;
  const state = appOptions.data();
  assert.ok(state.isSessionHomeMode);
  assert.equal(state.isWorkflowManagementMode, false);
  appOptions.mounted.call({ ...state, applyThemeMode() {} });
  for (const query of ["?view=workflows", "?view=workflow-runs&workflow_id=x", "?workflow_id=x"]) {
    window.location.search = query;
    assert.ok(appOptions.data().isWorkflowManagementMode);
  }
  window.location.search = "?run_id=x";
  const detail = appOptions.data();
  assert.equal(detail.isSessionHomeMode, false);
  assert.equal(detail.detailRunId, "x");
});

test("failed creation retains the prompt, retry enters the new draft with the full unsent text", async t => {
  const vm = home(), prompt = "测量样品\n并解析数据";
  vm.prompt = prompt;
  const stored = new Map(), urls = [];
  globalThis.window = { location: { assign: url => urls.push(url) }, sessionStorage: { setItem: (key, value) => stored.set(key, value) } };
  t.after(() => { delete globalThis.window; });
  const create = t.mock.method(workflowApi, "create", async () => ({id:"a/b"}));
  create.mock.mockImplementationOnce(async () => { throw Error("offline"); });
  await vm.startSession();
  assert.equal(vm.prompt, prompt);
  assert.equal(vm.starting, false);
  assert.match(vm.startError, /offline/);
  await Promise.all([vm.startSession(), vm.startSession()]);
  assert.equal(create.mock.callCount(), 2);
  const [title, graph] = create.mock.calls[1].arguments;
  assert.equal(title, "测量样品 并解析数据");
  assert.equal(graph.messaging_version, 2);
  assert.deepEqual(graph.nodes, []);
  assert.deepEqual(graph.edges, []);
  assert.deepEqual(urls, ["/?view=workflow-builder&workflow_id=a%2Fb&assistant=1"]);
  assert.equal(stored.get("draft-session-prompt:a/b"), prompt);
});
