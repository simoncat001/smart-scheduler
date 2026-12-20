import test from "node:test";
import assert from "node:assert/strict";
import { createSSRApp } from "vue";
import { renderToString } from "vue/server-renderer";
import appOptions from "../src/app-options.js";

function runState(api) {
  const state = {
    ...appOptions.methods, detailRunId: "one", detailRefreshEpoch: 0,
    executionDetail: null, api,
  };
  return state;
}

test("late detail from the previous run cannot replace the current detail or its packages", async () => {
  let resolveFirst;
  const state = runState(async path => {
    if (path === "/api/v1/runs/one") return new Promise(resolve => { resolveFirst = resolve; });
    if (path === "/api/v1/runs/two") return { execution: { id: "two" }, data_packages: [{ id: "two-packet" }] };
    return [];
  });
  const previous = state.refreshExecutionDetail();
  state.detailRunId = "two";
  await state.refreshExecutionDetail();
  resolveFirst({ execution: { id: "one" }, data_packages: [{ id: "one-packet" }] });
  await previous;
  assert.equal(state.executionDetail.execution.id, "two");
  assert.equal(state.executionDetail.data_packages[0].id, "two-packet");
});

const snapshot = {
  run_id: "one", revision: 4, status: "running", nodes: [{ node_id: "parse", status: "queued", attempt: 2 }],
  node_count: 1, packages: [{ id: "artifact-ref", source: "node_output", port: "spectrum",
    instrument_code: "XRD", validation_status: "validated", node_id: "collect", attempt: 1 }],
  package_count: 1, summary: "已完成采集", summary_revision: 2,
  previous_round: { run_id: "prior run", revision: 6, summary_revision: 5, summary: "上轮已校验样本", package_count: 3 },
};

test("context renders the packet source and the revision covered by an older model summary", async () => {
  const { default: Panel } = await import("../src/components/execution-context.js");
  const app = createSSRApp({ ...Panel, data() { return { ...Panel.data(), context: snapshot }; } }, { runId: "one" });
  const html = await renderToString(app);
  for (const value of ["artifact-ref", "XRD", "validated", "collect", "parse", "spectrum", "已完成采集", "v2", "v4",
    "上轮已校验样本", "v5", "v6", "/?run_id=prior%20run"]) {
    assert.ok(html.includes(value), value);
  }
});

test("context refresh retains the last good snapshot on failure and rejects data for another run", async t => {
  const { default: Panel } = await import("../src/components/execution-context.js");
  const { workflowApi } = await import("../src/workflow-api.js");
  const state = { ...Panel.data(), ...Panel.methods, runId: "one" };
  const read = t.mock.method(workflowApi, "runContext", async () => snapshot);
  await state.refresh();
  read.mock.mockImplementation(async () => { throw new Error("offline"); });
  await state.refresh();
  assert.equal(state.context, snapshot);
  assert.match(state.error, /offline/);
  read.mock.mockImplementation(async () => ({ ...snapshot, run_id: "other" }));
  await state.refresh();
  assert.equal(state.context, snapshot);
  assert.ok(state.error);
  read.mock.mockImplementation(async () => ({ ...snapshot, revision: 5 }));
  await state.refresh();
  assert.equal(state.context.revision, 5);
  assert.equal(state.error, "");
});

test("exhausted summary retries are visible alongside the current facts and last generated summary", async () => {
  const { default: Panel } = await import("../src/components/execution-context.js");
  const context = { ...snapshot, summary_status: "failed" };
  const app = createSSRApp({ ...Panel, data() { return { ...Panel.data(), context }; } }, { runId: "one" });
  const html = await renderToString(app);
  assert.match(html, /摘要生成失败/);
  assert.match(html, /重试次数已用尽/);
  assert.match(html, /artifact-ref/);
  assert.match(html, /已完成采集/);
});

test("zero and fractional reported progress render while omitted progress has no label", async () => {
  const { default: Panel } = await import("../src/components/execution-context.js");
  const nodes = [
    { node_id: "first", status: "queued", attempt: 1, progress: 0 },
    { node_id: "second", status: "running", attempt: 1, progress: 0.5 },
    { node_id: "third", status: "waiting_dependencies", attempt: 0 },
  ];
  const context = { ...snapshot, nodes, node_count: nodes.length };
  const app = createSSRApp({ ...Panel, data() { return { ...Panel.data(), context }; } }, { runId: "one" });
  const html = await renderToString(app);
  assert.match(html, /上报进度 0</);
  assert.match(html, /上报进度 0\.5</);
  assert.equal((html.match(/上报进度/g) || []).length, 2);
});
