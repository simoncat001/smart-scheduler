import assert from "node:assert/strict";
import test from "node:test";
import Panel from "../src/components/draft-session-panel.js";
import Conversation from "../src/components/assistant-conversation.js";
import { workflowApi } from "../src/workflow-api.js";

const graph = {nodes: [], edges: [], positions: {}};
const proposal = {nodes: [{id: "review", type: "manual_approval", label: "审批"}], edges: [], positions: {}};
const reply = {session_id: "s1", graph: proposal, summary: "加入审批", issues: []};

function panel(t, overrides = {}) {
  const rows = new Map();
  const original = Object.getOwnPropertyDescriptor(globalThis, "sessionStorage");
  Object.defineProperty(globalThis, "sessionStorage", {configurable:true, value:{
    setItem(k, v) { rows.set(k, String(v)); }, getItem(k) { return rows.get(k) ?? null; }, removeItem(k) { rows.delete(k); },
  }});
  t.after(() => {
    if (original) Object.defineProperty(globalThis, "sessionStorage", original);
    else delete globalThis.sessionStorage;
  });
  const session = {turns: [], record(id, question, answer) { this.turns.push({question, answer}); }};
  const previews = [], applied = [];
  const state = Object.assign(Panel.data(), Panel.methods, {
    workflowId: "w", snapshot: () => ({revision: 1, graph}), applyPreview: value => applied.push(value),
    $emit: (event, value) => previews.push(value), $refs: {conversation:session}, ...overrides,
  });
  state.selectSession("", []);
  state.prompt = "增加审批";
  return {state, session, previews, applied, rows};
}

test("scoped proposal previews current edits, resumes only matching history, and applies explicitly", async t => {
  const {state, session, applied, previews, rows} = panel(t);
  let request;
  t.mock.method(workflowApi, "proposeDraft", async (...args) => { request = args; return reply; });
  await state.generate();
  assert.deepEqual(request[3], {workflow_id: "w", base_graph: graph});
  assert.deepEqual(previews.at(-1), proposal);
  assert.equal(applied.length, 0);
  assert.equal(rows.size, 1);
  state.selectSession("other-session", []);
  assert.equal(previews.at(-1), null);
  state.selectSession("s1", session.turns);
  assert.deepEqual(previews.at(-1), proposal);
  await state.apply();
  assert.deepEqual(applied, [{base:{revision: 1, graph}, graph:proposal}]);
  assert.equal(previews.at(-1), null);
  assert.equal(rows.size, 0);
});

test("canvas changes while waiting do not display the old proposal", async t => {
  const {state, applied, previews} = panel(t);
  let finish;
  t.mock.method(workflowApi, "proposeDraft", () => new Promise(resolve => {finish = resolve;}));
  const sending = state.generate();
  state.snapshot = () => ({revision: 1, graph: proposal});
  finish(reply);
  await sending;
  assert.equal(previews.includes(proposal), false);
  assert.match(state.error, /画布|草稿/);
  assert.equal(applied.length, 0);
});

test("switching workflows ignores the old request even on an unsaved first session", async t => {
  const {state, session} = panel(t);
  let finish;
  t.mock.method(workflowApi, "proposeDraft", () => new Promise(resolve => {finish = resolve;}));
  const sending = state.generate();
  state.workflowId = "other";
  finish(reply);
  await sending;
  assert.equal(session.turns.length, 0);
  assert.equal(state.preview, null);
});

test("changed bases invalidate stored or pending previews and retry IDs", async t => {
  const {state, applied, session, rows} = panel(t);
  const ids = [];
  t.mock.method(workflowApi, "proposeDraft", async (prompt, sessionId, requestId) => {
    ids.push(requestId);
    if (ids.length < 3) throw Error("服务暂不可用");
    return reply;
  });
  await state.generate();
  await state.generate();
  assert.equal(ids[0], ids[1]);
  state.snapshot = () => ({revision: 2, graph});
  await state.generate();
  assert.notEqual(ids[1], ids[2]);
  state.snapshot = () => ({revision: 3, graph});
  state.selectSession("s1", session.turns);
  assert.equal(state.preview, null);
  assert.equal(rows.size, 0);
  await state.apply();
  assert.equal(applied.length, 0);
});

test("restoring workspace history requests only the newest session in its draft scope", async t => {
  const scope = "draft:w";
  const calls = [];
  t.mock.method(workflowApi, "assistantSessions", async value => {
    calls.push(value);return {sessions:[{session_id:"s2"},{session_id:"s1"}]};
  });
  t.mock.method(workflowApi, "assistantSession", async (value, id) => {
    calls.push([value, id]);return {turns:[{question:"加入审批", answer:"好"}]};
  });
  const state = Object.assign(Conversation.data(), Conversation.methods, {
    scope, isDraftEdit:true, $emit(){}, $refs:{},
  });
  await state.refresh();
  assert.equal(state.activeId, "s2");
  assert.deepEqual(calls, [scope, [scope,"s2"]]);
});

test("a new panel restores tab-local previews only after checking the latest owner-scoped turn", async t => {
  const {state, session, rows} = panel(t);
  t.mock.method(workflowApi, "proposeDraft", async () => reply);
  await state.generate();
  const events = [];
  const restored = Object.assign(Panel.data(), Panel.methods, {
    workflowId:"w", snapshot:state.snapshot, $emit:(event, value) => events.push(value),
  });
  restored.selectSession("someone-else", session.turns);
  assert.equal(restored.preview, null);
  restored.selectSession("s1", session.turns);
  assert.deepEqual(events.at(-1), proposal);
  restored.selectSession("s1", [...session.turns, {question:"新要求", answer:"新的回答"}]);
  assert.equal(restored.preview, null);
  assert.equal(rows.size, 0);
});

test("editing after a preview is displayed prevents applying and clears the overlay", async t => {
  const {state, applied, previews, rows} = panel(t);
  t.mock.method(workflowApi, "proposeDraft", async () => reply);
  await state.generate();
  state.snapshot = () => ({revision:1, graph:proposal});
  state.apply();
  assert.equal(applied.length, 0);
  assert.match(state.error, /画布已更改/);
  assert.equal(previews.at(-1), null);
  assert.equal(rows.size, 0);
});

test("the homepage prompt survives initial history recovery and remains unsent", t => {
  const {state, rows} = panel(t);
  rows.set("draft-session-prompt:w", "将审批移到预测之前");
  Panel.watch.workflowId.handler.call(state, "w");
  state.selectSession("existing", [{question:"first", answer:"answer"}]);
  assert.equal(state.prompt, "将审批移到预测之前");
  assert.equal(state.generating, false);
  assert.equal(state.request, null);
  assert.equal(rows.has("draft-session-prompt:w"), false);
});

test("reload preserves the chosen conversation or new-session state after checking the owner list", async t => {
  panel(t);
  const loaded = [];
  let ids = ["newer", "older"];
  t.mock.method(workflowApi, "assistantSessions", async scope => {
    assert.equal(scope, "draft:w");
    return {sessions:ids.map(session_id => ({session_id}))};
  });
  t.mock.method(workflowApi, "assistantSession", async (scope, id) => {
    loaded.push(id);
    return {turns:[{question:id, answer:"ok"}]};
  });
  const open = async () => {
    const state = Object.assign(Conversation.data(), Conversation.methods, {
      scope:"draft:w", isDraftEdit:true, $emit(){}, $refs:{},
    });
    await state.refresh();
    return state;
  };
  const first = await open();
  assert.equal(first.activeId, "newer");
  await first.switchTo("older");
  assert.equal((await open()).activeId, "older");
  ids = ["newer"];
  const fallback = await open();
  assert.equal(fallback.activeId, "newer");
  await fallback.switchTo("");
  const blank = await open();
  assert.equal(blank.activeId, "");
  assert.deepEqual(blank.turns, []);
  assert.deepEqual(loaded, ["newer", "older", "older", "newer"]);
  blank.record("fresh", "hi", "hello", []);
  ids.push("fresh");
  assert.equal((await open()).activeId, "fresh");
});

test("empty draft suggestions describe building a first graph, while populated drafts offer changes", () => {
  const examples = emptyCanvas => Conversation.computed.examples.call({emptyCanvas, isDraftEdit:true, isDraft:true});
  assert.match(examples(true)[0].prompt, /创建|生成|设计/);
  assert.doesNotMatch(examples(true).map(row => row.prompt).join(" "), /保留其他|调整.*第一个仪器/);
  assert.match(examples(false)[0].prompt, /当前草稿/);
  assert.notDeepEqual(examples(true), examples(false));
});
