import test from "node:test";
import assert from "node:assert/strict";

const helpers = await import("../src/workflow-monitor.js").catch(() => ({}));

test("a queued resource request is distinct from execution and upload", () => {
  assert.equal(helpers.workflowStateLabel("retry_wait", "data_parse", 2), "等待解析重试");
  for (const type of ["instrument_task", "data_upload", "data_collect"]) {
    assert.equal(helpers.workflowStateLabel("waiting_resource", type, 2, "collection"), "等待设备");
  }
});

test("business start labels require running and preserve acceptance as receipt only", () => {
  for (const [type, label] of [["instrument_task", "实验开始"], ["data_collect", "数据采集开始"], ["data_parse", "数据解析开始"]]) {
    assert.equal(helpers.workflowStateLabel("accepted", type, 2), "已接收");
    assert.equal(helpers.workflowStateLabel("queued", type, 2), "已排队");
    assert.equal(helpers.workflowStateLabel("running", type, 2), label);
    assert.equal(helpers.workflowStateLabel("running", type, 1), "进行中");
  }
});
const runtime = () => ({ run_id: "run-1", workflow_version_id: "version-1", status: "running",
graph: { schema_version: 1, nodes: [
  { id: "xrd-a", type: "data_upload", label: "XRD A", config: { instrument_code: "xrd" }, inputs: {}, outputs: {} },
  { id: "xrd-b", type: "data_upload", label: "XRD B", config: { instrument_code: "xrd" }, inputs: {}, outputs: {} },
  { id: "mat", type: "model_inference", label: "MAT", config: {}, inputs: {}, outputs: {} },
], edges: [{ source: "xrd-a", target: "mat" }], positions: { "xrd-a": { x: 104, y: 320 } } },
nodes: [
  { node_id: "xrd-a", node_run_id: "job-a", status: "completed", attempt: 1, outputs: { result: { sample: "A" } } },
  { node_id: "xrd-b", node_run_id: "job-b", status: "queued", attempt: 1, outputs: {} },
  { node_id: "mat", node_run_id: "job-m", status: "waiting_dependencies", attempt: 0, outputs: {} },
] });

test("same-type instances retain separate ownership and results", () => {
  const monitor = helpers.runtimeToMonitor(runtime());
  assert.deepEqual(monitor.nodes.map(n => n.code), ["xrd-a", "xrd-b", "mat"]);
  assert.equal(monitor.nodes[0].nodeRunId, "job-a");
  assert.equal(monitor.nodes[0].outputs.result.sample, "A");
  assert.equal(monitor.nodes[1].statusLabel, "待上传");
  assert.deepEqual(monitor.nodes[1].outputs, {});
  assert.equal(monitor.nodes[2].title, "MAT");
  assert.equal(monitor.nodes[2].statusLabel, "等待依赖");
  assert.equal(monitor.links[0].source, "xrd-a");
});

test("all parallel characterization nodes waiting for dependencies or acceptance remain pending upload", () => {
  for (const status of ["waiting_dependencies", "queued", "accepted"]) {
    assert.equal(helpers.workflowStateLabel(status, "data_upload"), "待上传");
  }
  assert.equal(helpers.workflowStateLabel("needs_attention", "data_upload"), "需处理");
  assert.equal(helpers.workflowStateLabel("waiting_approval", "manual_approval"), "待审批");
});

test("runtime rendering requires the pinned graph, never guessed fixed nodes or current draft", () => {
  const input = runtime(); delete input.graph;
  assert.throws(() => helpers.runtimeToMonitor(input), /版本|流程图/);
});

test("default center positions are preserved and status-only updates never replace graph with outputs", () => {
  const input = runtime(); const monitor = helpers.runtimeToMonitor(input);
  assert.deepEqual(monitor.graph.positions["xrd-a"], { x: 104, y: 320 });
  input.nodes[0].outputs.result.sample = "modified";
  assert.equal(monitor.nodes[0].outputs.result.sample, "A");
  assert.equal(monitor.completed, 1);
  assert.equal(monitor.total, 3);
});

test("operator controls only expose dispatched executor attempts or manual approval", () => {
  assert.deepEqual(helpers.availableNodeOperations({ rawStatus: "waiting_dependencies", attempt: 0, type: "data_upload", definition: { executor: { kind: "device" } } }), []);
  assert.deepEqual(helpers.availableNodeOperations({ rawStatus: "waiting_approval", attempt: 0, type: "manual_approval", definition: { executor: null } }), ["approve"]);
  assert.deepEqual(helpers.availableNodeOperations({ rawStatus: "needs_attention", attempt: 1, type: "data_upload", definition: { executor: { kind: "device" }, retry_policy: { max_attempts: 1 } } }), ["cancel"]);
  const dispatchedCompute = { rawStatus: "needs_attention", attempt: 1, definition: { executor: { kind: "compute" }, retry_policy: { max_attempts: 2 } } };
  assert.deepEqual(helpers.availableNodeOperations({ ...dispatchedCompute, type: "data_parse" }), ["retry", "cancel"]);
  assert.deepEqual(helpers.availableNodeOperations({ ...dispatchedCompute, type: "model_inference" }), []);
});
