import test from "node:test";
import assert from "node:assert/strict";
import appOptions from "../src/app-options.js";

function dashboard(failingPath) {
  const state = {
    schedules: ["old schedule"], executions: ["last good execution"],
    pendingExecutions: ["pending"], requests: [],
    async api(path) {
      this.requests.push(path);
      if (path === failingPath) throw new Error("unavailable");
      if (path.includes("schedules")) return ["new schedule"];
      return [];
    },
    setMessage(message, type) { this.message = message; this.messageType = type; },
  };
  return state;
}

test("one failed endpoint retains last good data while successful homepage modules update", async () => {
  const state = dashboard("/api/v1/executions?limit=24");
  await appOptions.methods.refreshDashboard.call(state);
  assert.deepEqual(state.schedules, ["new schedule"]);
  assert.deepEqual(state.executions, ["last good execution"]);
  assert.deepEqual(state.pendingExecutions, []);
  assert.equal(state.messageType, "error");
  assert.ok(state.lastUpdatedAt instanceof Date);
});

test("dashboard loads scheduling endpoints", async () => {
  const state = dashboard();
  await appOptions.methods.refreshDashboard.call(state);
  assert.deepEqual(state.requests, [
    "/api/v1/schedules",
    "/api/v1/executions?limit=24",
    "/api/v1/executions?status=awaiting_feedback&limit=12",
  ]);
  assert.equal(state.messageType, undefined);
});

test("legacy monitor finishes at the feedback gate", () => {
  const state = { ...appOptions.methods };
  const execution = {
    id: "legacy-run",
    status: "success",
    instrument_states: ["xrd", "eds", "nanoindentation"].map(instrument_code => ({ instrument_code, status: "parsed" })),
  };
  const monitor = state.executionMonitor(execution);
  assert.deepEqual(monitor.nodes.map(node => node.code), ["magnetron_sputtering", "xrd", "eds", "nanoindentation"]);
  assert.deepEqual(state.executionFlowNodes(execution), monitor.nodes);
  assert.equal(monitor.gateStatus, "open");
  assert.equal(monitor.gateLabel, "表征反馈已齐套");
});

test("schedule creation submits generic fields and delays the first dispatch", async () => {
  const calls = [];
  const state = {
    ...appOptions.methods,
    scheduleForm: { name: " 设备巡检 ", target: " instruments/inspection ", interval: 10 },
    async api(path, options) {
      calls.push([path, options.method, JSON.parse(options.body)]);
      return { id: "inspection", next_run_at: "2026-12-02T09:00:00Z" };
    },
    async refreshDashboard() {},
  };
  await state.createSchedule();
  assert.deepEqual(calls, [
    ["/api/v1/schedules", "POST", {
      name: "设备巡检", target: "instruments/inspection", base_interval_seconds: 10,
      start_in_seconds: 10, retry_delay_seconds: 10,
    }],
  ]);
  assert.equal(state.scheduleCreationMessage.tone, "success");
  assert.match(state.scheduleCreationMessage.text, /首次派发/);
});
