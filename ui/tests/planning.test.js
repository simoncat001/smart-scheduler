import assert from "node:assert/strict";
import test from "node:test";
import appOptions from "../src/app-options.js";
import Center from "../src/planning/center.js";
import { createPlanningApi, errorText, planningApi } from "../src/planning/api.js";
import {
  DAY, WEEK, canApply, makeLanes, mergeOverrides, planStats, simulationRequest, timelineWindow,
} from "../src/planning/model.js";
import { experimentRequest } from "../src/planning/experiment.js";
import { revisedGraph } from "../src/planning/draft.js";
import Resources from "../src/planning/resources.js";
import TaskEditor from "../src/planning/task-editor.js";

function fixture(mode = "live") {
  const makeTask = id => ({ id, name: id, priority: 4, duration: 120 });
  const a = { id: "a", resource_id: "x", slot: 1, start: 0, end: 120 };
  const b = { id: "b", resource_id: "x", slot: 2, start: 30, end: 150 };
  return {
    mode, revision: "snapshot", token: "test",
    tasks: [makeTask("a"), makeTask("b")], resources: [{ id: "x", capacity: 2, available: [0, 30] }],
    plan: {
      entries: [a, b], metrics: { wait_p95: 30, on_time: 90, makespan: 150 },
      baseline: { entries: [{ ...b, slot: 1 }], metrics: { wait_p95: 60, on_time: 100, makespan: 250 } },
    },
  };
}

test("planning route does not start the old dashboard polling loop", t => {
  globalThis.window = { location: { search: "?view=planning" }, localStorage: { getItem() {} } };
  t.after(() => { delete globalThis.window; });
  const vm = { ...appOptions.data(), ...appOptions.methods, applyThemeMode() {} };
  assert.ok(vm.isPlanningMode);
  assert.equal(vm.isWorkflowManagementMode, false);
  appOptions.mounted.call(vm);
  vm.syncAutoRefresh();
  assert.equal(vm.refreshTimer, null);
});

test("parallel machine slots and baseline stay separate, focused day covers both plans", () => {
  const board = fixture();
  const lanes = makeLanes(board);
  assert.equal(lanes.length, 2);
  assert.equal(lanes[1].entries[0].task.name, "b");
  assert.equal(lanes[1].available, 30);
  assert.equal(lanes[0].baseline[0].id, "b");
  assert.equal(timelineWindow(board, DAY, true, true), 300);
  assert.equal(timelineWindow(board, DAY, false, true), DAY);
  assert.equal(timelineWindow(board, WEEK, true, true), WEEK);
  const stats = planStats(board.plan);
  assert.equal(stats[0].tone, "good");
  assert.equal(stats[1].tone, "bad");
  assert.equal(stats[1].delta, "-10 个百分点");
});

test("an empty board uses the full horizon and does not imply zero wait or 100 percent on time", () => {
  const metrics = { wait_p95: null, on_time: null, makespan: null, utilization: 0, throughput: 0 };
  const board = { resources: [], tasks: [], plan: { entries: [], metrics, baseline: { entries: [], metrics } } };
  assert.deepEqual(makeLanes(board), []);
  assert.equal(timelineWindow(board, DAY, true, true), DAY);
  assert.equal(timelineWindow(board, WEEK, true, true), WEEK);
  assert.deepEqual(planStats(board.plan).map(item => item.value), ["—", "—", 0, 0, "—"]);
});

test("a user can explicitly clear a deadline and update priority without losing previous adjustments", () => {
  const board = fixture();
  let change;
  TaskEditor.methods.submit.call({
    task: { ...board.tasks[0], deadline: 420 }, priority: 9, deadline: "", minutes: 130, $emit(event, value) { change = value; },
  });
  const overrides = mergeOverrides([{ id: "a", deadline: 420 }, { id: "b", priority: 2 }], [change]);
  const payload = simulationRequest(board, DAY, { overrides, prompt: " 推荐 ", model: false });
  assert.equal(payload.prompt, "推荐");
  assert.equal(payload.use_model, false);
  assert.equal(payload.revision, board.revision);
  assert.deepEqual(payload.overrides, [{ id: "a", deadline: null, priority: 9, duration: 130 }, { id: "b", priority: 2 }]);
  assert.deepEqual(payload.extra, []);
});

test("manual edits to a simulated insert take precedence over earlier suggestions", () => {
  const vm = { ...Center.methods, inserted: true, extra: [{ id: "extra-a", priority: 3 }],
    overrides: [{ id: "extra-a", priority: 10, deadline: 90 }], simulate(body) { this.request = body; } };
  vm.adjust({ id: "extra-a", priority: 2, duration: 15 });
  assert.deepEqual(vm.request.overrides, [{ id: "extra-a", priority: 2, deadline: 90, duration: 15 }]);
});

test("simulated inserts, history, demonstrations and expired tokens cannot be applied", () => {
  assert.equal(canApply(fixture("replay"), []), false);
  assert.equal(canApply(fixture("demo"), []), false);
  assert.equal(canApply(fixture(), [{ id: "extra-a" }]), false);
  assert.equal(canApply({ ...fixture(), token: null }, []), false);
  assert.equal(canApply(fixture(), []), true);
});

test("application requires confirmation and drops the token after conflict while retaining server detail", async t => {
  const vm = { ...Center.methods, ...Center.data(), board: fixture(), applicable: true, modal: "apply" };
  const apply = t.mock.method(planningApi, "apply", async () => { throw { status: 409, detail: "设备被占用" }; });
  await vm.apply();
  assert.equal(apply.mock.callCount(), 0);
  vm.confirmed = true;
  await vm.apply();
  assert.deepEqual(apply.mock.calls[0].arguments, ["test"]);
  assert.equal(vm.board.token, null);
  assert.equal(vm.confirmed, false);
  assert.match(vm.error, /设备被占用/);
  assert.match(errorText({ detail: [{ msg: "检查字段" }] }), /检查字段/);
});

test("only verified stopped or attention-required reservations are releasable", async t => {
  const release = t.mock.method(planningApi, "release", async () => {});
  const vm = { ...Resources.data(), ...Resources.methods, live: true, release: { id: "attempt", status: "running" },
    reason: "人员现场核实", confirmed: true, $emit() {} };
  await vm.submit();
  vm.release.status = "terminated";
  vm.confirmed = false;
  await vm.submit();
  assert.equal(release.mock.callCount(), 0);
  vm.confirmed = true;
  await vm.submit();
  assert.deepEqual(release.mock.calls[0].arguments, ["attempt", "人员现场核实"]);
});

test("historical stop check is scoped to the matching conflict and resets when equipment changes", async t => {
  const vm = { ...Resources.data(), ...Resources.methods, live: true, board: fixture(),
    edit: { id: "r", managed: true }, confirmed: true };
  const save = t.mock.method(planningApi, "resource", async () => {
    throw { status: 409, detail: "请核实历史指令，存在未确认任务" };
  });
  await vm.submit();
  assert.equal(vm.priorCheck, true);
  await vm.submit();
  assert.equal(save.mock.callCount(), 1);
  vm.priorStopped = true;
  vm.resetCheck();
  assert.equal(vm.priorStopped, false);
  assert.equal(vm.confirmed, false);
  vm.confirmed = true;
  save.mock.mockImplementation(async () => { throw { status: 409, detail: "配置已更新" }; });
  await vm.submit();
  assert.equal(vm.priorCheck, false);
  assert.equal(save.mock.calls[1].arguments[1].prior_stopped, false);
});

test("recommendation edits only same-name numeric runtime parameters on the selected node", () => {
  const graph = { nodes: [{ id: "a", runtime_params: { temp: 310, pressure: "0.38", existing: true } },
    { id: "b", runtime_params: { temp: 330 } }], edges: [] };
  const next = revisedGraph(graph, "a", { temp: 400, pressure: .4, unknown: 99 });
  assert.deepEqual(next.nodes[0].runtime_params, { temp: 400, pressure: "0.38", existing: true });
  assert.deepEqual(next.nodes[1], graph.nodes[1]);
  assert.equal(graph.nodes[0].runtime_params.temp, 310);
  assert.throws(() => revisedGraph(graph, "b", { pressure: .4 }), /同名/);
});

test("experiment input preserves zero values and rejects duplicate names and non-numeric values", () => {
  const request = { metric: "z", direction: "min", count: 2, target: 0, dimensions: [{ name: "x", low: -1, high: 1 }],
    rows: [{ x: [0], value: 0 }] };
  assert.deepEqual(experimentRequest(request).observations, [{ parameters: { x: 0 }, value: 0 }]);
  assert.throws(() => experimentRequest({ ...request, dimensions: [...request.dimensions, ...request.dimensions] }), /重复/);
  assert.throws(() => experimentRequest({ ...request, rows: [{ x: [NaN], value: 0 }] }), /数值/);
});

test("planning API encodes owner identifiers and maps confirmed actions to separate endpoints", async () => {
  const calls = [];
  const api = createPlanningApi(async (url, { method, body }) => {
    calls.push([url, method, body && JSON.parse(body)]);
    return Response.json({});
  });
  await api.board("demo", WEEK);
  await api.simulate({ mode: "demo" });
  await api.resource("r/2", { revision: "v" });
  await api.release("a/1", "checked");
  await api.apply("t");
  await api.observations("flow/node:output.x", ["a", "b"]);
  await api.experiment({ count: 3 });
  assert.deepEqual(calls.map(([url, ...args]) => [url.replace("/api/v1/planning", ""), ...args]), [
    ["/board?mode=demo&horizon=10080", "GET", undefined],
    ["/simulate", "POST", { mode: "demo" }],
    ["/resources/r%2F2", "PUT", { revision: "v" }],
    ["/release/a%2F1", "POST", { confirmed: true, reason: "checked" }],
    ["/apply", "POST", { token: "t", confirmed: true }],
    ["/observations?metric=flow%2Fnode%3Aoutput.x&parameters=a%2Cb", "GET", undefined],
    ["/experiment", "POST", { count: 3 }],
  ]);
});
