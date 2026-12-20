import assert from "node:assert/strict";
import test from "node:test";
import MemoryRecord from "../src/components/assistant-memory-record.js";
import { workflowApi } from "../src/workflow-api.js";

function record(changes = {}) {
  const state = Object.assign(MemoryRecord.data(), MemoryRecord.methods, {
    scope:"execution:r1", disabled:false, execute:callback => callback(), reload:async () => {},
    memory:{id:"m",revision:2,text:"first",lifecycle:"active",detail_ref:"proof:2",...changes},
    events:[], $emit(type, item) { this.events.push([type, item]); },
  });
  for (const [name, getter] of Object.entries(MemoryRecord.computed)) {
    Object.defineProperty(state, name, {get:() => getter.call(state)});
  }
  return state;
}

test("conflict retains unsaved text and requires a deliberate revision change before resubmitting", async t => {
  const row = record();
  row.startForm("edit"); row.text = "mine";
  const api = t.mock.method(workflowApi, "reviseMemory", async () => {
    throw Object.assign(new Error("记忆已被修改"), {status:409});
  });
  row.reload = async () => { row.memory = {...row.memory, revision:3, text:"theirs"}; };
  await row.saveForm();
  assert.equal(row.text, "mine");
  assert.equal(row.baseRevision, 2);
  assert.equal(row.staleForm, true);
  assert.match(row.error, /请核对/);
  await row.saveForm();
  assert.equal(api.mock.callCount(), 1);
  assert.deepEqual(api.mock.calls[0].arguments, ["execution:r1","m","mine",2]);
  row.startForm("edit");
  assert.equal(row.baseRevision, 3);
  assert.equal(row.text, "mine");
});

test("expiry uses a future local time converted to ISO and rejects elapsed times", async t => {
  const row = record();
  const api = t.mock.method(workflowApi, "changeMemoryLifecycle", async () => ({...row.memory, revision:3}));
  row.startForm("expiry");
  row.expiry = "2000-01-01T08:30";
  await row.saveForm();
  assert.equal(api.mock.callCount(), 0);
  row.expiry = "2099-07-05T08:30";
  await row.saveForm();
  assert.deepEqual(api.mock.calls[0].arguments, ["execution:r1","m","set_expiry",2,new Date("2099-07-05T08:30").toISOString()]);
  assert.equal(row.events[0][0], "updated");
});

test("state actions enforce allowed transitions, cancellation and the displayed revision", async t => {
  const row = record({lifecycle:"archived"});
  const api = t.mock.method(workflowApi, "changeMemoryLifecycle", async () => ({...row.memory, lifecycle:"active",revision:3}));
  let confirmed = false;
  const previous = globalThis.window;
  globalThis.window = {confirm:() => confirmed};
  try {
    await row.changeState("activate");
    confirmed = true;
    await row.changeState("refute");
    assert.equal(api.mock.callCount(), 0);
    await row.changeState("activate");
    assert.deepEqual(api.mock.calls[0].arguments, ["execution:r1","m","activate",2]);
    row.memory = {...row.memory, lifecycle:"invalid"};
    await row.changeState("activate");
    assert.equal(api.mock.callCount(), 1);
  } finally {
    if (previous === undefined) delete globalThis.window;
    else globalThis.window = previous;
  }
});

test("evidence is scoped and revision-bound, supports pagination and ignores responses for an old row", async t => {
  const row = record();
  let finish;
  const api = t.mock.method(workflowApi, "memoryDetail", (...args) => new Promise(resolve => {
    const offset = args[2];
    finish = () => resolve({memory_ref:"m", detail_ref:"proof:2", revision:2, offset, text:offset === 0 ? "🧪" : "证据", next_offset:offset === 0 ? 1 : null});
  }));
  const first = row.showDetail(); finish(); await first;
  const second = row.showDetail(true); finish(); await second;
  assert.equal(row.detail, "🧪证据");
  assert.deepEqual(api.mock.calls.map(call => call.arguments), [["execution:r1","proof:2",0,800],["execution:r1","proof:2",1,800]]);
  const old = row.showDetail();
  row.scope = "execution:another"; finish(); await old;
  assert.equal(row.detail, "🧪证据");
  row.clearInspection(); row.memory = {...row.memory, lifecycle:"expired"};
  await row.showDetail();
  assert.equal(api.mock.callCount(), 3);
  assert.equal(row.detail, "");
});

test("a mismatched evidence page never displays as proof of the selected revision", async t => {
  const row = record();
  t.mock.method(workflowApi, "memoryDetail", async () => ({memory_ref:"other", detail_ref:"proof:2", revision:2, offset:0,text:"foreign",next_offset:null}));
  await row.showDetail();
  assert.equal(row.inspection, "");
  assert.match(row.error, /不匹配/);
});

test("a scheduled expiry is visible and removes evidence access", () => {
  const row = record({expires_at:"2020-01-01T00:00:00Z"});
  row.trackExpiry();
  assert.equal(row.state, "expired");
  assert.equal(row.evidenceAvailable, false);
  assert.equal(row.restorable, true);
});

test("a previous scope cannot populate the new conversation or release its pending action", async t => {
  const {default: Conversation} = await import("../src/components/assistant-conversation.js");
  const state = Object.assign(Conversation.data(), Conversation.methods, {scope:"execution:one", disabled:false, $emit() {}});
  const replies = {};
  t.mock.method(workflowApi, "assistantSessions", scope => new Promise(resolve => {replies[scope] = resolve;}));
  t.mock.method(workflowApi, "assistantMemories", async (scope, all) => ({memories:[{id:scope, all}]}));
  const old = state.refresh();
  state.scope = "execution:two";
  Conversation.watch.scope.call(state);
  replies["execution:one"]({sessions:[{session_id:"foreign"}]});
  await old;
  assert.equal(state.busy, true);
  assert.deepEqual(state.sessions, []);
  replies["execution:two"]({sessions:[{session_id:"current"}]});
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(state.sessions, [{session_id:"current"}]);
  assert.deepEqual(state.memories, [{id:"execution:two", all:true}]);
  assert.equal(state.busy, false);
});
