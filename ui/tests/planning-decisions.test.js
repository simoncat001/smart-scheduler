import assert from "node:assert/strict";
import test from "node:test";
import Center from "../src/planning/center.js";
import { planningApi } from "../src/planning/api.js";
import * as model from "../src/planning/model.js";
import Resources from "../src/planning/resources.js";
import DeadlineField from "../src/planning/deadline-field.js";

const anchor = "2026-12-31T15:50:45Z";
const absolute = "2027-01-01T01:30:00+08:00";
function snapshot(input = null) {
  const tasks = [{ id: "x", name: "刻蚀", duration: 45, priority: 2, resource_ids: ["device"] },
    { id: "y", name: "镀膜", duration: 45, priority: 3, resource_ids: ["device"] }];
  const row = (id, start) => ({ id, resource_id: "device", slot: 1, start, end: start + 45 });
  const current = { tasks, entries: [row("x", 0), row("y", 45)], blocked: [], metrics: { wait_p95: 45 },
    run_estimates: [{ run_id: "y-run", end: 90 }] };
  return {
    mode: "live", anchor, current, revision: "abc",
    tasks: [...tasks.map(t => ({ ...t, ...input?.overrides.find(entry => entry.id === t.id) })), ...(input?.extra || [])],
    resources: [{ id: "device", managed: true, available: [0], capacity: 1 }, { id: "other", managed: false }],
    plan: { entries: [row("y", 0), row("x", 45)], metrics: { wait_p95: 30 }, baseline: current, blocked: [] },
    alerts: [], run_estimates: [{ run_id: "y-run", end: 45 }], impact: { changes: [] },
    ...(input && { token: input.extra.length ? null : "new", expires_at: "2026-12-31T16:00:45Z",
      intent: { source: "rules", overrides: [] } }),
  };
}
function view() {
  const vm = { ...Center.data(), ...Center.methods };
  for (const [name, get] of Object.entries(Center.computed)) Object.defineProperty(vm, name, { get });
  vm.setBoard(snapshot());
  return vm;
}

test("wall time and presets use Beijing through midnight regardless of the browser time zone", () => {
  assert.equal(model.beijingInput(anchor), "2026-12-31T23:50");
  assert.equal(model.beijingInput(anchor, 60), "2027-01-01T00:50");
  assert.equal(model.deadlineInput({ deadline_at: absolute, deadline: 99 }, anchor), "2027-01-01T01:30");
  assert.equal(model.deadlineInput({ deadline: 0 }, anchor), "2026-12-31T23:50");
  assert.deepEqual(model.deadlineChange("2027-01-01T01:30"), { deadline_at: absolute });
  assert.deepEqual(model.deadlineChange(""), { deadline: null });
  assert.deepEqual(model.mergeOverrides([{ id: "x", deadline: 30 }], [{ id: "x", deadline_at: absolute }]),
    [{ id: "x", deadline_at: absolute }]);
  assert.deepEqual(model.mergeOverrides([{ id: "x", deadline_at: absolute }], [{ id: "x", deadline: null }]),
    [{ id: "x", deadline: null }]);
});

test("the one-hour shortcut follows the server clock at click time and keeps the whole hour", async t => {
  let elapsed = 0;
  t.mock.method(Date, "now", () => 123456 + elapsed);
  const vm = view();
  const field = { ...Center.provide.call(vm), ...DeadlineField.methods };
  elapsed = 15 * 60_000;
  assert.equal(field.preset("hour"), "2027-01-01T01:06");
  assert.equal(field.preset("tomorrow"), "2027-01-02T18:00");
  t.mock.method(planningApi, "revision", async () => ({ revision: "abc", now: "2026-12-31T16:12:00Z" }));
  await vm.checkRevision();
  assert.equal(field.preset("hour"), "2027-01-01T01:12");
  assert.equal(field.preset("today"), "2027-01-01T18:00");
  elapsed += 18 * 3600_000;
  assert.equal(field.preset("today"), "");
});

test("live view starts with authoritative queue and independent estimates; suggested view compares against it", () => {
  const vm = view();
  assert.equal(vm.display.plan.entries[0].id, "x");
  assert.equal(vm.selected, "x");
  assert.equal(vm.display.run_estimates[0].end, 90);
  assert.deepEqual(vm.display.resources.map(item => item.id), ["device"]);
  assert.equal(vm.applicable, false);
  vm.showQueue(false);
  assert.equal(vm.display.plan.entries[0].id, "y");
  assert.equal(vm.display.run_estimates[0].end, 45);
  assert.equal(vm.display.plan.baseline, vm.board.current);
  assert.equal(vm.applicable, false);
  assert.equal(vm.board.resources.length, 2);
  const lane = model.makeLanes({ ...vm.display, resources: [{ id: "device", available: [null], capacity: 1 }] })[0];
  assert.equal(lane.available, null);
});

test("simulation retains strategy, deadlines and inserts across a new horizon; undo never resends model prompts", async t => {
  const vm = view();
  vm.model = true;
  const request = t.mock.method(planningApi, "simulate", async body => {
    const data = snapshot(body);
    if (body.prompt) {
      data.intent = { source: "model", summary: "已修改", overrides: [{ id: "y", deadline: 99 }] };
      data.tasks[1].deadline_at = absolute;
    }
    return data;
  });
  await vm.simulate({ prompt: "调整镀膜", strategy: "deadline" });
  assert.equal(vm.applicable, true);
  assert.deepEqual(vm.overrides, [{ id: "y", deadline_at: absolute }]);
  const inserted = { id: "extra-a", name: "急件", resource_ids: ["device"] };
  await vm.insert(inserted);
  assert.equal(vm.applicable, false);
  await vm.resizeWindow(model.WEEK);
  assert.equal(vm.horizon, model.WEEK);
  assert.equal(vm.strategy, "deadline");
  assert.equal(request.mock.calls[2].arguments[0].strategy, "deadline");
  assert.deepEqual(request.mock.calls[2].arguments[0].extra, [inserted]);
  assert.equal(request.mock.calls[2].arguments[0].use_model, false);
  await vm.undo();
  assert.deepEqual(vm.extra, []);
  assert.equal(vm.horizon, model.WEEK);
  assert.equal(vm.applicable, true);
  assert.ok(request.mock.calls.slice(1).every(c => !c.arguments[0].prompt));
  vm.showQueue(true);
  assert.equal(vm.applicable, false);
  vm.showQueue(false);
  assert.equal(vm.applicable, true);
});

test("changed revision invalidates confirmation, preserves surviving edits, and asks for another review", async t => {
  const vm = view();
  const request = t.mock.method(planningApi, "simulate", async body => ({ ...snapshot(body), revision: body.revision }));
  t.mock.method(planningApi, "revision", async () => ({ revision: "def", now: anchor }));
  t.mock.method(planningApi, "board", async () => ({ ...snapshot(), revision: "def", tasks: snapshot().tasks.slice(0, 1) }));
  await vm.simulate({ overrides: [{ id: "x", priority: 6 }, { id: "y", priority: 7 }] });
  vm.modal = "apply";
  vm.confirmed = true;
  await vm.checkRevision();
  assert.equal(vm.applicable, false);
  assert.equal(vm.confirmed, false);
  assert.ok(vm.stale);
  assert.equal(vm.modal, "");
  await vm.refresh();
  assert.deepEqual(request.mock.calls[1].arguments[0].overrides, [{ id: "x", priority: 6 }]);
  assert.equal(request.mock.calls[1].arguments[0].revision, "def");
  assert.match(vm.notice, /1 项/);
  assert.equal(vm.applicable, true);
  assert.equal(vm.confirmed, false);
  assert.deepEqual(vm.history, []);
});

test("stale probe returning after refresh cannot disable a newer preview", async t => {
  const vm = view();
  let resolve;
  t.mock.method(planningApi, "revision", () => new Promise(done => { resolve = done; }));
  const pending = vm.checkRevision();
  vm.setBoard({ ...snapshot(), revision: "updated" });
  resolve({ revision: "old", now: anchor });
  await pending;
  assert.equal(vm.stale, "");
  assert.equal(vm.board.revision, "updated");
});

test("server clock determines expiration and failed recalculation does not discard inputs", async t => {
  const vm = view();
  const simulate = t.mock.method(planningApi, "simulate", async body => snapshot(body));
  await vm.simulate({ overrides: [{ id: "x", priority: 9 }], strategy: "flow" });
  t.mock.method(planningApi, "revision", async () => ({ revision: "abc", now: "2026-12-31T16:00:46Z" }));
  await vm.checkRevision();
  assert.equal(vm.applicable, false);
  assert.match(vm.stale, /过期/);
  simulate.mock.mockImplementation(async () => { throw new Error("暂时离线"); });
  await vm.simulate({ overrides: [{ id: "x", priority: 1 }], strategy: "balanced", horizon: model.WEEK });
  assert.deepEqual(vm.overrides, [{ id: "x", priority: 9 }]);
  assert.equal(vm.horizon, model.DAY);
  assert.equal(vm.strategy, "flow");
  assert.equal(vm.applicable, false);
});

test("prefilling a discovered device sends nothing until confirmed and always starts unmanaged", async t => {
  const item = { id: "xrd", name: "衍射仪", gateway_id: "g", adapter_id: "a", instrument_code: "xrd",
    capacity: 1, managed: false, workflow_name: "测试流程" };
  const vm = { ...Resources.data(), ...Resources.methods, board: snapshot(), live: true, $emit() {} };
  t.mock.method(planningApi, "deviceSuggestions", async () => ({ suggestions: [item] }));
  const put = t.mock.method(planningApi, "resource", async () => {});
  await vm.discover();
  assert.equal(vm.suggestions.length, 1);
  vm.prefill(item);
  assert.equal(vm.edit.managed, false);
  assert.equal(vm.edit.gateway_id, "g");
  assert.equal(vm.resource, null);
  assert.equal(vm.confirmed, false);
  await vm.submit();
  assert.equal(put.mock.callCount(), 0);
  vm.confirmed = true;
  await vm.submit();
  assert.equal(put.mock.callCount(), 1);
  assert.equal(put.mock.calls[0].arguments[1].workflow_name, undefined);
});

test("ambiguous assistant prompt keeps earlier inputs and can be retried for one specific task", async t => {
  const vm = view();
  vm.prompt = "优先安排薄膜复测";
  const saved = vm.board;
  const simulate = t.mock.method(planningApi, "simulate", async input => {
    const result = snapshot(input);
    if (!input.scope_id) {
      result.token = null;
      result.intent = { summary: "存在同名任务", choices: ["x", "y"], overrides: [] };
    } else result.intent = { source: "rules", summary: "已明确", overrides: [{ id: input.scope_id, priority: 10 }] };
    return result;
  });
  await vm.simulate({ prompt: vm.prompt });
  assert.equal(vm.board, saved);
  assert.equal(vm.modal, "choose");
  assert.equal(vm.choices.length, 2);
  assert.equal(vm.prompt, "优先安排薄膜复测");
  assert.equal(vm.applicable, false);
  await vm.simulate({ prompt: vm.prompt, scopeId: "y", selected: "y" });
  assert.equal(simulate.mock.calls[1].arguments[0].scope_id, "y");
  assert.equal(vm.selected, "y");
  assert.equal(vm.modal, "");
  assert.deepEqual(vm.overrides, [{ id: "y", priority: 10 }]);
  assert.equal(vm.history.length, 1);
});

test("confirmation shows the actual deadline instead of the rounded minute offset", () => {
  const task = { deadline_at: absolute, deadline: 99 };
  assert.equal(model.deadlineLabel(task, anchor), model.when(absolute));
  assert.notEqual(model.deadlineLabel(task, anchor), model.when(anchor, 99));
  assert.equal(model.deadlineLabel({ deadline: 99 }, anchor), model.when(anchor, 99));
  const before = { ...task, priority: 3, duration: 60 };
  const after = { priority: 10, duration: 30, deadline: null };
  assert.equal(model.confirmationDetails(after, before, anchor),
    "优先级 3 → 10 · 耗时 1 小时 → 30 分钟 · 截止 01/01 01:30 → 无截止要求");
  assert.equal(model.confirmationDetails(before, before, anchor),
    "优先级 3 · 耗时 1 小时 · 截止 01/01 01:30");
});

test("an unrecognized prompt can be corrected without losing pending edits or applying an old token", async t => {
  const vm = view();
  t.mock.method(planningApi, "simulate", async input => {
    const result = snapshot(input);
    if (input.prompt) {
      result.token = null;
      result.intent = { source: "rules", summary: "未找到对应的运行编号", overrides: [] };
    }
    return result;
  });
  await vm.simulate();
  assert.ok(vm.applicable);
  const original = vm.board;
  vm.prompt = "样品复测 · abcdef00 优先";
  vm.editTask({ id: "x", priority: 9 });
  assert.equal(await vm.simulate({ prompt: vm.prompt }), false);
  assert.equal(vm.board, original);
  assert.equal(vm.history.length, 1);
  assert.equal(vm.prompt, "样品复测 · abcdef00 优先");
  assert.equal(vm.promptHint, "未找到对应的运行编号");
  assert.deepEqual(vm.pending, [{ id: "x", priority: 9 }]);
  vm.clearInputs();
  assert.equal(vm.applicable, false);
});

test("pending task edits guard an older token and travel together to the next simulation", async t => {
  const vm = view();
  const requests = t.mock.method(planningApi, "simulate", async body => snapshot(body));
  await vm.simulate({ overrides: [{ id: "x", priority: 3 }] });
  assert.equal(vm.applicable, true);
  vm.editTask({ id: "x", priority: 8, deadline_at: absolute });
  vm.editTask({ id: "y", duration: 90 });
  assert.equal(vm.applicable, false);
  vm.editTask({ id: "x", deadline_at: absolute });
  assert.deepEqual(vm.trialOverrides, [{ id: "x", priority: 3, deadline_at: absolute }, { id: "y", duration: 90 }]);
  assert.equal(requests.mock.callCount(), 1);
  await vm.resizeWindow(model.WEEK);
  assert.deepEqual(requests.mock.calls[1].arguments[0].overrides,
    [{ id: "x", priority: 3, deadline_at: absolute }, { id: "y", duration: 90 }]);
  assert.deepEqual(vm.pending, []);
  assert.equal(vm.applicable, true);
  vm.editTask({ id: "y", priority: "" });
  await vm.simulate();
  assert.equal(requests.mock.callCount(), 2);
  assert.match(vm.error, /优先级/);
  vm.clearInputs();
  assert.deepEqual(vm.pending, []);
  assert.equal(vm.applicable, true);
});

test("a missed release invalidates a queue estimate even before the next device event", async t => {
  const vm = view();
  vm.board.resources[0].available = [3];
  vm.board.resources[0].status = "busy";
  t.mock.method(planningApi, "revision", async () => ({ revision: "abc", now: "2026-12-31T15:53:46Z" }));
  await vm.checkRevision();
  assert.match(vm.stale, /预计可用时间/);
});
