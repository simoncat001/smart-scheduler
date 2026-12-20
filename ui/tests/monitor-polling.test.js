import assert from "node:assert/strict";
import test from "node:test";
import appOptions from "../src/app-options.js";
import Manager from "../src/components/workflow-manager.js";
import { createWorkflowApi, workflowApi } from "../src/workflow-api.js";

function mockPage(t) {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const page = new EventTarget();
  globalThis.document = page;
  t.after(() => { delete globalThis.document; });
  return hidden => {
    page.hidden = hidden;
    page.dispatchEvent(new Event("visibilitychange"));
  };
}

function deferred() {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return { promise, resolve };
}

test("stalled reads time out and free the next poll without cancelling writes", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const fetcher = t.mock.method(globalThis, "fetch", async (_, { signal }) => {
    assert.ok(signal);
    return new Promise((_, reject) => {
      signal.addEventListener("abort", () => reject(signal.reason), { once: true });
    });
  });
  const vm = { ...appOptions.methods, executions: [], pendingExecutions: [] };
  const stalled = vm.refreshDashboard();
  const catalog = assert.rejects(workflowApi.catalog(), /超时/);
  t.mock.timers.tick(60000);
  await Promise.all([stalled, catalog]);
  assert.match(vm.message.text, /超时/);
  assert.equal(vm.dashboardRefresh, null);
  fetcher.mock.mockImplementation(async () => Response.json([]));
  await vm.refreshDashboard();
  assert.notEqual(vm.message.tone, "error");

  const api = createWorkflowApi(async (_, options) => {
    assert.equal(options.signal, undefined);
    return Response.json({ id: "draft" });
  });
  assert.equal((await api.create("实验", {})).id, "draft");
});

test("a slow dashboard poll cannot overlap another tick or undo a manual refresh", async t => {
  mockPage(t);
  const first = deferred();
  const api = t.mock.fn(async () => ["fresh"]);
  api.mock.mockImplementationOnce(() => first.promise);
  const vm = { ...appOptions.methods, api, autoRefreshEnabled: true };
  vm.syncAutoRefresh();
  const old = vm.refreshDashboard();
  t.mock.timers.tick(24000);
  assert.equal(api.mock.callCount(), 3);
  await vm.refreshDashboard();
  assert.deepEqual(vm.schedules, ["fresh"]);
  first.resolve(["outdated"]);
  await old;
  assert.deepEqual(vm.schedules, ["fresh"]);
  t.mock.timers.tick(12000);
  assert.equal(api.mock.callCount(), 9);
  appOptions.beforeUnmount.call(vm);
});

test("messaging health from an older dashboard refresh cannot replace newer results", async t => {
  const slow = deferred();
  const health = t.mock.method(workflowApi, "health", async () => ({ status: "fresh" }));
  health.mock.mockImplementationOnce(() => slow.promise);
  const vm = { ...appOptions.methods, api: async () => [{ workflow_runtime: {} }] };
  const old = vm.refreshDashboard();
  await new Promise(resolve => setImmediate(resolve));
  await vm.refreshDashboard();
  slow.resolve({ status: "outdated" });
  await old;
  assert.equal(vm.workflowHealth.status, "fresh");
});

test("detail polling pauses in the background, resumes once and obeys the switch", t => {
  const hide = mockPage(t);
  const refreshExecutionDetail = t.mock.fn();
  const vm = { ...appOptions.methods, refreshExecutionDetail, autoRefreshEnabled: true, isExecutionDetailMode: true };
  vm.syncAutoRefresh();
  t.mock.timers.tick(12000);
  assert.equal(refreshExecutionDetail.mock.callCount(), 1);
  hide(true);
  t.mock.timers.tick(36000);
  assert.equal(refreshExecutionDetail.mock.callCount(), 1);
  hide(false);
  assert.equal(refreshExecutionDetail.mock.callCount(), 2);
  vm.autoRefreshEnabled = false;
  vm.syncAutoRefresh();
  hide(true);
  hide(false);
  t.mock.timers.tick(12000);
  assert.equal(refreshExecutionDetail.mock.callCount(), 2);
});

test("a failed dashboard sync keeps the last successful time and a retry clears the warning", async () => {
  const lastUpdatedAt = new Date(0);
  const vm = {
    ...appOptions.methods, lastUpdatedAt, pendingExecutions: [], executions: [],
    async api() { throw Error("offline"); },
  };
  await vm.refreshDashboard();
  assert.equal(vm.message.tone, "error");
  assert.equal(vm.message.text.match(/offline/g)?.length, 1);
  assert.equal(vm.lastUpdatedAt, lastUpdatedAt);
  vm.api = async () => [];
  await vm.refreshDashboard();
  assert.notEqual(vm.message.tone, "error");
  assert.notEqual(vm.lastUpdatedAt, lastUpdatedAt);
});

test("catalog polling lets a slow read finish and a manual page change takes priority", async t => {
  const hide = mockPage(t);
  const catalog = t.mock.method(workflowApi, "catalog", async (_, offset) => [{ offset }]);
  const vm = { ...Manager.methods, pageSize: 50, offset: 0 };
  await Manager.mounted.call(vm);
  const slow = deferred();
  catalog.mock.mockImplementationOnce(() => slow.promise);
  t.mock.timers.tick(16000);
  assert.equal(catalog.mock.callCount(), 2);
  await vm.page(1);
  slow.resolve([{ offset: 0 }]);
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(vm.rows, [{ offset: 50 }]);
  hide(true);
  t.mock.timers.tick(16000);
  assert.equal(catalog.mock.callCount(), 3);
  Manager.beforeUnmount.call(vm);
  hide(false);
  assert.equal(catalog.mock.callCount(), 3);
});

test("list recovery clears only the refresh error and preserves action failures", async t => {
  const catalog = t.mock.method(workflowApi, "catalog", async () => []);
  catalog.mock.mockImplementationOnce(async () => { throw Error("offline"); });
  const vm = { ...Manager.methods, error: "action failed" };
  await vm.refresh(false);
  assert.equal(vm.refreshError, "offline");
  await vm.refresh(false);
  assert.equal(vm.refreshError, "");
  assert.equal(vm.error, "action failed");
});

test("unmount during the initial catalog read leaves no timer or late rows", async t => {
  mockPage(t);
  const first = deferred();
  const catalog = t.mock.method(workflowApi, "catalog", () => first.promise);
  const vm = { ...Manager.methods, rows: [] };
  const mounted = Manager.mounted.call(vm);
  Manager.beforeUnmount.call(vm);
  first.resolve([{ id: "late" }]);
  await mounted;
  t.mock.timers.tick(8000);
  assert.equal(catalog.mock.callCount(), 1);
  assert.deepEqual(vm.rows, []);
});
