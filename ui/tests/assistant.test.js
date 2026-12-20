import test from "node:test";
import assert from "node:assert/strict";
import { createWorkflowApi, workflowApi } from "../src/workflow-api.js";
import Diagnosis from "../src/components/execution-diagnosis.js";
import DraftAssistant from "../src/components/workflow-draft-assistant.js";
import AssistantComposer from "../src/components/assistant-composer.js";

function component(options, props = {}) {
  return Object.assign(options.data(), options.methods, {$refs:{conversation:{record() {}}}}, props);
}

test("assistant requests use the scoped endpoints and send only the question or prompt", async () => {
  const calls = [];
  const api = createWorkflowApi(async (path, options) => {
    calls.push([path, options.method, JSON.parse(options.body)]);
    return Response.json({});
  });
  await api.diagnose("run/1", "卡在哪里？");
  await api.proposeDraft("实验后审批");
  assert.deepEqual(calls, [
    ["/api/v1/executions/run%2F1/assistant/diagnose", "POST", {question:"卡在哪里？"}],
    ["/api/v1/workflow-assistant/draft", "POST", {prompt:"实验后审批"}],
  ]);
});

test("continuations and history/memory management send owner scope through the assistant API", async () => {
  const calls = [];
  const api = createWorkflowApi(async (path, options) => {
    calls.push([options.method, path, options.body && JSON.parse(options.body)]);
    return options.method === "DELETE" ? new Response(null, {status:204}) : Response.json({});
  });
  await api.diagnose("r", "下一步？", "s1");
  await api.proposeDraft("增加审批", "s2");
  const scope = "execution:r";
  await api.assistantSessions(scope);
  await api.assistantSession(scope, "s1");
  await api.deleteAssistantSession(scope, "s1");
  await api.assistantMemories(scope);
  await api.remember(scope, "s1", "备注");
  await api.forget(scope, "m1");
  assert.deepEqual(calls.slice(0,2).map(call => call[2].session_id), ["s1","s2"]);
  assert.deepEqual(calls.slice(2), [
    ["GET","/api/v1/workflow-assistant/sessions?scope=execution%3Ar",undefined],
    ["GET","/api/v1/workflow-assistant/sessions/s1?scope=execution%3Ar",undefined],
    ["DELETE","/api/v1/workflow-assistant/sessions/s1?scope=execution%3Ar",undefined],
    ["GET","/api/v1/workflow-assistant/memories?scope=execution%3Ar",undefined],
    ["POST","/api/v1/workflow-assistant/sessions/s1/memories?scope=execution%3Ar",{text:"备注"}],
    ["DELETE","/api/v1/workflow-assistant/memories/m1?scope=execution%3Ar",undefined],
  ]);
});

test("a diagnosis cannot appear after its execution view is left", async t => {
  let finish;
  t.mock.method(workflowApi, "diagnose", () => new Promise(resolve => {finish = resolve;}));
  const state = component(Diagnosis, {execution:{id:"run-1"}, question:"卡在哪里？"});
  const pending = state.ask();
  Diagnosis.beforeUnmount.call(state);
  finish({answer:"旧实例", evidence:[]});
  await pending;
  assert.equal(state.result, null);
});

test("evidence links resolve only against this execution's nodes and packages", () => {
  const state = component(Diagnosis, {
    execution:{id:"r1", workflow_runtime:{graph:{nodes:[{id:"upload"}]}, nodes:[{node_id:"upload", node_run_id:"instance-2"}]}},
    packages:[{id:"p1"}],
  });
  assert.equal(state.nodeTarget("instance-2"), "instance-2");
  assert.equal(state.nodeTarget("other-node"), undefined);
  assert.equal(state.evidenceHref({kind:"package", target_id:"p1"}), "#execution-package-p1");
  assert.equal(state.evidenceHref({kind:"run", target_id:"r1"}), "#execution-summary");
  assert.equal(state.evidenceHref({kind:"package", target_id:"foreign"}), null);
});

test("generation remains a preview until the user saves to a new independent workflow", async t => {
  const graph = {nodes:[{id:"review",label:"审批"}], edges:[]};
  const proposal = {summary:"审批", issues:["待补设置"], graph};
  const generated = t.mock.method(workflowApi, "proposeDraft", async () => proposal);
  const created = t.mock.method(workflowApi, "create", async () => ({id:"new-id", name:"确认流程"}));
  const state = component(DraftAssistant, {prompt:"按顺序审批", $emit:() => {}});
  await state.generate();
  assert.equal(generated.mock.callCount(), 1);
  assert.deepEqual(state.preview, proposal);
  assert.equal(created.mock.callCount(), 0);
  state.name = "确认流程";
  await state.saveNew();
  await state.saveNew();
  assert.equal(created.mock.callCount(), 1);
  assert.deepEqual(created.mock.calls[0].arguments, ["确认流程", graph]);
  assert.equal(state.saved.id, "new-id");
});

test("a late draft failure cannot appear after switching sessions", async t => {
  let reject;
  t.mock.method(workflowApi, "proposeDraft", () => new Promise((_, fail) => {reject = fail;}));
  const state = component(DraftAssistant, {prompt:"第一次描述"});
  const pending = state.generate();
  state.selectSession("another-session");
  reject(new Error("旧请求失败"));
  await pending;
  assert.equal(state.preview, null);
  assert.equal(state.error, "");
  assert.equal(state.generating, false);
});

test("configuration saves only changed fields and keeps blank credentials", async () => {
  const {default: Settings} = await import("../src/components/assistant-settings.js");
  const state = component(Settings);
  state.displaySettings({base_url:"https://gateway.test/v1", model:"current", api_key_configured:true, database_configured:true, database_backend:"postgresql", editable:true});
  state.modelName = " next ";
  assert.deepEqual(Settings.computed.changes.call(state), {model:"next"});
  state.apiKey = "fixture-key";
  state.databaseUrl = "postgresql://synthetic:example@localhost/test";
  assert.equal(Settings.computed.changes.call(state).api_key, "fixture-key");
  state.displaySettings({base_url:"https://gateway.test/v1", model:"next", editable:true});
  assert.equal(state.apiKey, "");
  assert.equal(state.databaseUrl, "");
});

test("configuration endpoint reads public fields and updates by PUT", async () => {
  const calls = [];
  const api = createWorkflowApi(async (path, options) => {
    calls.push([path, options.method, options.body]);
    return Response.json({editable:false});
  });
  await api.assistantSettings();
  await api.updateAssistantSettings({model:"fixture"});
  assert.deepEqual(calls, [
    ["/api/v1/workflow-assistant/settings", "GET", undefined],
    ["/api/v1/workflow-assistant/settings", "PUT", JSON.stringify({model:"fixture"})],
  ]);
});

for (const [title, options, endpoint, submit, edit, input] of [
  ["diagnosis", Diagnosis, "diagnose", "ask", "editQuestion", "question"],
  ["draft", DraftAssistant, "proposeDraft", "generate", "editPrompt", "prompt"],
]) {
  test(title + " retries a lost response with its ID and rotates on success, edits and session changes", async t => {
    let fail = true;
    const ids = [];
    t.mock.method(workflowApi, endpoint, async (...args) => {
      ids.push(args.at(-1));
      if (fail) throw Error("response lost");
      return {session_id:"s1", answer:"ok", summary:"ok"};
    });
    const state = component(options, {sessionId:"s1", execution:{id:"run"}, [input]:"问题"});
    await state[submit]();
    assert.equal(state[input], "问题");
    fail = false;
    await state[submit]();
    assert.equal(state[input], "");
    assert.match(ids[0], /^[0-9a-f-]{36}$/);
    assert.equal(ids[0], ids[1]);
    fail = true;
    const resultKey = title === "draft" ? "preview" : "result";
    const lastResult = state[resultKey];
    state[edit]("继续问");
    assert.equal(state[resultKey], lastResult);
    await state[submit]();
    assert.equal(state[input], "继续问");
    assert.equal(state[resultKey], lastResult);
    assert.notEqual(ids[1], ids[2]);
    state[edit]("修改了问题");
    await state[submit]();
    assert.notEqual(ids[2], ids[3]);
    state.selectSession("s2");
    assert.equal(state[resultKey], null);
    state[edit]("修改了问题");
    await state[submit]();
    assert.equal(ids.length, 5);
    assert.notEqual(ids[3], ids[4]);
  });
}

test("the composer sends on deliberate shortcuts and leaves IME and multiline editing alone", () => {
  const state = {canSend: true, $emit: event => emissions.push(event), ...AssistantComposer.methods};
  const emissions = [];
  let prevented = 0;
  function press(options) {
    state.shortcutSend({key: "Enter", preventDefault: () => prevented++, ...options});
  }
  press({});
  press({ctrlKey: true, isComposing: true});
  press({metaKey: true, keyCode: 229});
  assert.equal(prevented, 0);
  press({ctrlKey: true});
  press({metaKey: true});
  press({ctrlKey: true, repeat: true});
  state.canSend = false;
  press({metaKey: true});
  assert.deepEqual(emissions, ["send", "send"]);
});
