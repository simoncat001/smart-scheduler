import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { BrowserFixture } from "./fixtures/workflow-browser.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const browser = await chromium.launch({ headless: true, channel: process.env.PLAYWRIGHT_CHANNEL || "chrome" });
const base = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5174/";
const fixture = new BrowserFixture();
fixture.mode = "workflow";
fixture.drafts.push({id:"current", name:"当前草稿", revision:1, graph:fixture.graph});

try {
  const desktopSize = {width:1440, height:900};
  const mobileSize = {width:390, height:844};
  const context = await browser.newContext({viewport:desktopSize});
  context.setDefaultTimeout(10000);
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await context.route("**/api/**", route => fixture.handle(route));
  const draftPrompts = [];
  const receipts = [{call_id:"tool-call-1", tool:"get_workflow_template", status:"succeeded",
    arguments_sha256:"1".repeat(64), result_sha256:"2".repeat(64)}];
  let turns = [];
  const requests = [];
  const notes = new Map();
  const noteHistory = new Map();
  const noteId = randomUUID();
  const sessionId = randomUUID();

  function changeNote(scope, action, changes, id = noteId) {
    const old = notes.get(id);
    const note = { id, session_id:sessionId, text:"", lifecycle:"active", expires_at:null, ...old, ...changes,
      revision:(old?.revision ?? 0) + 1, updated_at:new Date().toISOString() };
    const checksum = createHash("sha256").update(`{"text": ${JSON.stringify(note.text)}}`).digest("hex");
    note.detail_ref = note.lifecycle === "active" ? `agent-memory:${id}@${note.revision}:${checksum}` : undefined;
    note.scope = scope;
    notes.set(id, note);
    const history = noteHistory.get(id) || [];
    history.push({ memory_id:id, action, lifecycle:note.lifecycle, revision:note.revision, checksum,
      expires_at:note.expires_at, recorded_at:note.updated_at });
    noteHistory.set(id, history);
    return note;
  }
  const settings = {editable:true, base_url:"https://fixture.test/v1", model:"old-model", api_key_configured:true,
    database_configured:true, database_backend:"postgresql", backend_database_backend:"mysql"};
  const changes = [];
  await context.route("**/workflow-assistant/settings", route => {
    if (route.request().method() === "PUT") {
      changes.push(route.request().postDataJSON());
      if (changes.at(-1).model) settings.model = changes.at(-1).model;
    }
    return route.fulfill({json:settings});
  });
  let finishDraft;
  const waitingForModel = new Promise(resolve => { finishDraft = resolve; });
  await context.route("**/workflow-assistant/draft", async route => {
    const body = route.request().postDataJSON();
    draftPrompts.push(body);
    if (draftPrompts.length === 1) return route.abort("failed");
    if (draftPrompts.length === 2) await waitingForModel;
    turns.push({question:body.prompt, answer:"生成了表征流程", tool_receipts:receipts});
    return route.fulfill({json:{session_id:sessionId, summary:"生成了表征流程", issues:["检查模型配置"], graph:fixture.graph, tool_receipts:receipts}});
  });
  await context.route(/\/workflow-assistant\/(sessions|memories).*\?scope=/, route => {
    const url = new URL(route.request().url());
    const method = route.request().method();
    const scope = url.searchParams.get("scope");
    const path = url.pathname.split("/workflow-assistant/")[1];
    const body = route.request().postDataJSON() || {};
    requests.push({path, method, scope, body, params:Object.fromEntries(url.searchParams)});
    const fail = (status, detail) => route.fulfill({status, json:{detail}});
    if (path === "sessions" && method === "GET") {
      const sessions = scope === "draft" && turns.length ? [{session_id:sessionId, updated_at:new Date().toISOString()}] : [];
      return route.fulfill({json:{sessions}});
    }
    if (path === `sessions/${sessionId}` && scope === "draft") {
      if (method === "GET") return route.fulfill({json:{session_id:sessionId, turns}});
      if (method === "DELETE") {
        turns = [];
        return route.fulfill({status:204, body:""});
      }
    }
    if (path === `sessions/${sessionId}/memories` && method === "POST" && scope === "draft") {
      const note = changeNote(scope, "remember", {text:body.text});
      return route.fulfill({json:note});
    }
    const scoped = Array.from(notes.values()).filter(note => note.scope === scope);
    if (path === "memories" && method === "GET") {
      const all = url.searchParams.get("include_inactive") === "true";
      return route.fulfill({json:{memories:scoped.filter(note => all || note.lifecycle === "active")}});
    }
    if (path === "memories/detail" && method === "GET") {
      const note = scoped.find(item => item.detail_ref && item.detail_ref === url.searchParams.get("ref"));
      if (!note) return fail(404, "记忆引用已失效");
      const offset = Number(url.searchParams.get("offset") || 0);
      const end = Math.min(note.text.length, offset + Number(url.searchParams.get("max_chars") || 800));
      return route.fulfill({json:{memory_ref:note.id, detail_ref:note.detail_ref, revision:note.revision,
        text:note.text.slice(offset, end), offset, next_offset:end === note.text.length ? null : end}});
    }
    const [, id, endpoint] = path.split("/");
    const current = scoped.find(note => note.id === id);
    if (!current) return fail(404, "记忆不存在");
    if (endpoint === "audit" && method === "GET") return route.fulfill({json:{revisions:noteHistory.get(id)}});
    if (!endpoint && method === "DELETE") {
      notes.delete(id);
      noteHistory.delete(id);
      return route.fulfill({status:204, body:""});
    }
    if (body.expected_revision !== current.revision) return fail(409, "记忆已更新，请重新加载");
    if (!endpoint && method === "PATCH") return route.fulfill({json:changeNote(scope, "revise", {text:body.text}, id)});
    if (endpoint === "lifecycle" && method === "POST") {
      const states = {archive:"archived", activate:"active", refute:"refuted", expire:"expired", set_expiry:"active"};
      if (!states[body.action]) return fail(422, "未知操作");
      return route.fulfill({json:changeNote(scope, body.action, {lifecycle:states[body.action], expires_at:body.expires_at ?? null}, id)});
    }
    return fail(404, "未模拟的接口");
  });
  await context.route("**/runs/preview-run", route => route.fulfill({
    json:{execution:fixture.execution(), recommendations:[], events:[], data_packages:[{id:"fixture-package", instrument_code:"XRD"}]},
  }));
  await context.route("**/assistant/diagnose", route => route.fulfill({
    json:{session_id:"run-session", answer:"等待表征完成。", evidence:[
      {id:"1", kind:"node", target_id:"job-xrd", label:"查看 XRD 节点"},
      {id:"2", kind:"package", target_id:"fixture-package", label:"查看 XRD 数据包"},
    ]},
  }));
  await context.route("**/workflow/nodes/job-xrd", route => route.fulfill({
    json:{run_id:"preview-run",node_run_id:"job-xrd",version:1,status:"waiting_dependencies",attempts:[]},
  }));

  await page.goto(base + "?view=workflow-builder&workflow_id=current");
  const label = page.getByLabel("节点名称", {exact:true});
  await label.fill("未保存的实验节点");
  await page.getByRole("button", {name:"AI 编排助手"}).click();
  const dialog = page.getByRole("dialog");
  const transcript = dialog.getByLabel("对话记录", {exact:true});
  const input = dialog.getByLabel("流程需求");
  const sessionList = dialog.getByRole("navigation", {name:"历史会话"});
  const memoryButton = dialog.getByRole("button", {name:"记忆备注", exact:true});
  const backToChat = dialog.getByRole("button", {name:"返回对话"});
  async function verifyComposerBounds(workspace = dialog) {
    const geometry = await workspace.evaluate(el => {
      const rect = node => {
        const {x, y, right, bottom} = node.getBoundingClientRect();
        return {x, y, right, bottom};
      };
      const log = el.querySelector("[aria-label='对话记录']");
      return {dialog:rect(el), composer:rect(el.querySelector(".chat-composer")), send:rect(el.querySelector(".chat-send")),
        transcript:rect(log), transcriptWidth:log.clientWidth, transcriptScrollWidth:log.scrollWidth,
        viewport:{x:0, y:0, right:innerWidth, bottom:innerHeight}, scrollWidth:el.scrollWidth, width:el.clientWidth};
    });
    const inside = (child, parent) => child.x >= parent.x - 1 && child.y >= parent.y - 1
      && child.right <= parent.right + 1 && child.bottom <= parent.bottom + 1;
    assert.ok(inside(geometry.dialog, geometry.viewport), "conversation dialog must fit the viewport");
    assert.ok(inside(geometry.composer, geometry.dialog), "composer must stay visible without scrolling");
    assert.ok(inside(geometry.send, geometry.composer), "send button must fit the composer");
    assert.ok(geometry.transcript.bottom - geometry.transcript.y >= 120, "conversation needs room for several lines of text");
    assert.ok(geometry.transcript.bottom <= geometry.composer.y + 1, "the composer must leave messages unobscured");
    assert.ok(geometry.transcriptScrollWidth <= geometry.transcriptWidth + 1, "message and receipt text fit the transcript");
    assert.ok(geometry.scrollWidth <= geometry.width + 1, "conversation must not scroll horizontally");
  }
  await input.waitFor();
  await verifyComposerBounds();
  const firstSuggestion = dialog.locator(".chat-suggestions button").first();
  await firstSuggestion.click();
  assert.match(await input.inputValue(), /XRD.*EDS/);
  assert.equal(await input.evaluate(el => el === document.activeElement), true);
  assert.equal(draftPrompts.length, 0, "choosing a suggestion only fills the composer");
  const settingsOpened = context.waitForEvent("page");
  await dialog.getByRole("link", {name:"助手配置"}).click();
  const settingsPage = await settingsOpened;
  await settingsPage.getByRole("heading", {name:"助手配置"}).waitFor();
  await settingsPage.getByText(/当前调度库使用 MySQL/).waitFor();
  assert.equal(await settingsPage.getByLabel("API 密钥", {exact:false}).inputValue(), "");
  assert.equal(await settingsPage.getByLabel("PostgreSQL 连接串").inputValue(), "");
  await settingsPage.getByLabel("模型名称").fill("new-model");
  await settingsPage.getByRole("button", {name:"保存配置"}).click();
  await settingsPage.getByText("配置已保存。").waitFor();
  assert.deepEqual(changes, [{model:"new-model"}]);
  await settingsPage.getByLabel("API 密钥", {exact:false}).fill("fixture-key");
  await settingsPage.getByLabel("PostgreSQL 连接串").fill("postgresql://localhost/test");
  await settingsPage.getByRole("button", {name:"保存配置"}).click();
  await settingsPage.waitForFunction(() => [...document.querySelectorAll('input[type="password"]')].every(input => !input.value));
  assert.equal(changes[1].database_url, "postgresql://localhost/test");
  Object.assign(settings, {editable:false, base_url:"", model:"", api_key_configured:false, database_configured:false,
    backend_database_backend:null, database_backend:null});
  await settingsPage.reload();
  await settingsPage.getByText(/当前为只读视图/).waitFor();
  assert.equal(await settingsPage.getByLabel("模型名称").count(), 0);
  assert.equal(await settingsPage.getByRole("button", {name:"保存配置"}).count(), 0);
  await settingsPage.close();
  await dialog.getByLabel("流程需求").fill("做完表征后执行模型节点");
  await dialog.getByRole("button", {name:"生成预览"}).click();
  await dialog.getByRole("alert").waitFor();
  assert.equal(await input.inputValue(), "做完表征后执行模型节点");
  await input.press("Control+Enter");
  try {
    await transcript.getByText("做完表征后执行模型节点", {exact:true}).waitFor();
    assert.equal(await dialog.locator(".chat-send").isDisabled(), true);
  } finally {
    finishDraft();
  }
  await dialog.getByText("检查模型配置").waitFor();
  assert.equal(await input.inputValue(), "");
  assert.equal(fixture.drafts.length, 1);
  await dialog.getByLabel("流程需求").fill("在刚才流程的末尾加审批");
  await dialog.getByRole("button", {name:"生成预览"}).click();
  await transcript.getByText("在刚才流程的末尾加审批", {exact:true}).waitFor();
  await transcript.getByText("生成了表征流程", {exact:true}).nth(1).waitFor();
  assert.equal(await transcript.getByText("生成了表征流程", {exact:true}).count(), 2);
  await verifyComposerBounds();
  assert.equal(draftPrompts[0].session_id, undefined);
  assert.match(draftPrompts[0].request_id, /^[a-f0-9-]{36}$/);
  assert.equal(draftPrompts[0].request_id, draftPrompts[1].request_id);
  assert.notEqual(draftPrompts[1].request_id, draftPrompts[2].request_id);
  assert.equal(draftPrompts[2].session_id, sessionId);
  await memoryButton.click();
  await dialog.getByLabel("记住一条备注").fill("分支需要人工审批");
  await dialog.getByRole("button", {name:"保存备注"}).click();
  const record = dialog.locator("article.assistant-memory-record");
  await record.getByText("分支需要人工审批", {exact:true}).waitFor();
  const longText = "表征审批依据。" + "每个样品需要检查。".repeat(105) + "末页凭据";
  await record.getByRole("button", {name:"编辑", exact:true}).click();
  await record.getByLabel("备注内容").fill(longText);
  await record.getByRole("button", {name:"保存修改"}).click();
  await record.getByText(longText, {exact:true}).waitFor();
  assert.equal(notes.get(noteId).revision, 2);
  await Promise.all([
    page.waitForResponse(response => response.url().includes("/audit?") && response.ok()),
    record.getByRole("button", {name:"审计记录"}).click(),
  ]);
  const audit = record.locator("section").filter({has:page.getByRole("heading", {name:"审计记录"})});
  await audit.getByText(/修订 1 · 新增/).waitFor();
  await audit.getByText(/修订 2 · 编辑/).waitFor();
  assert.equal(await audit.locator("code").last().textContent(), "SHA-256 " + noteHistory.get(noteId).at(-1).checksum);
  await Promise.all([
    page.waitForResponse(response => response.url().includes("/memories/detail?") && response.ok()),
    record.getByRole("button", {name:"证据详情"}).click(),
  ]);
  const nextPage = record.getByRole("button", {name:"加载下一页"});
  await nextPage.waitFor();
  await Promise.all([
    page.waitForResponse(response => response.url().includes("/memories/detail?") && response.ok()),
    nextPage.click(),
  ]);
  const pages = requests.filter(item => item.path === "memories/detail");
  assert.equal(pages[0].params.ref, notes.get(noteId).detail_ref);
  assert.equal(pages[1].params.ref, pages[0].params.ref);
  assert.equal(Number(pages[1].params.offset), 800);
  const evidence = record.locator("section").filter({has:page.getByRole("heading", {name:"证据详情"})});
  await evidence.getByText(longText, {exact:true}).waitFor();
  assert.equal(await nextPage.count(), 0);

  async function changeLifecycle(buttonName, status, action) {
    const revision = notes.get(noteId).revision;
    page.once("dialog", confirmation => confirmation.accept());
    await record.getByRole("button", {name:buttonName, exact:true}).click();
    await record.getByText(status, {exact:true}).waitFor();
    assert.equal(notes.get(noteId).revision, revision + 1);
    assert.deepEqual(requests.filter(item => item.path.endsWith("/lifecycle")).at(-1).body,
      {action, expected_revision:revision});
  }
  await changeLifecycle("归档", "已归档", "archive");
  assert.equal(await record.getByRole("button", {name:"证据详情"}).count(), 0);
  await changeLifecycle("恢复", "有效", "activate");
  await changeLifecycle("反驳", "已反驳", "refute");
  await changeLifecycle("恢复", "有效", "activate");
  await record.getByRole("button", {name:"设置到期时间"}).click();
  const future = `${new Date().getFullYear() + 2}-06-01T12:00`;
  await record.getByLabel("到期时间（本地时间）").fill(future);
  await Promise.all([
    page.waitForResponse(response => response.url().includes("/lifecycle?") && response.ok()),
    record.getByRole("button", {name:"保存到期时间"}).click(),
  ]);
  const expiry = requests.filter(item => item.path.endsWith("/lifecycle")).at(-1).body;
  assert.equal(expiry.action, "set_expiry");
  assert.ok(Date.parse(expiry.expires_at) > Date.now());
  await changeLifecycle("立即过期", "已过期", "expire");
  await changeLifecycle("恢复", "有效", "activate");

  await record.getByRole("button", {name:"编辑", exact:true}).click();
  await record.getByLabel("备注内容").fill("我尚未保存的修改");
  const oldRevision = notes.get(noteId).revision;
  changeNote("draft", "revise", {text:"另一位操作员刚保存的内容"});
  const patchesBeforeConflict = requests.filter(item => item.method === "PATCH").length;
  await Promise.all([
    page.waitForResponse(response => response.url().includes("/memories/") && response.status() === 409),
    record.getByRole("button", {name:"保存修改"}).click(),
  ]);
  await dialog.getByText(/请核对/).waitFor();
  await record.getByText("另一位操作员刚保存的内容", {exact:true}).waitFor();
  const patches = requests.filter(item => item.method === "PATCH");
  assert.equal(patches.length, patchesBeforeConflict + 1);
  assert.equal(patches.at(-1).body.expected_revision, oldRevision);
  assert.equal(notes.get(noteId).revision, oldRevision + 1);
  assert.equal(await record.getByLabel("备注内容").inputValue(), "我尚未保存的修改");
  await record.getByRole("button", {name:"使用当前修订继续"}).click();
  await record.getByRole("button", {name:"保存修改"}).click();
  await record.getByText("我尚未保存的修改", {exact:true}).waitFor();
  assert.equal(requests.filter(item => item.method === "PATCH").at(-1).body.expected_revision, oldRevision + 1);
  assert.ok(requests.some(item => item.path === "memories" && item.params.include_inactive === "true"));
  await backToChat.click();
  await dialog.getByLabel("新草稿名称").fill("新建材料流程");
  await dialog.getByRole("button", {name:"保存为新草稿"}).click();
  const saved = dialog.getByRole("link", {name:"在新标签页编辑草稿"});
  await saved.waitFor();
  assert.match(await saved.getAttribute("href"), new RegExp(fixture.drafts[1].id));
  await dialog.getByRole("button", {name:"新会话", exact:true}).click();
  assert.equal(await dialog.getByLabel("流程需求").inputValue(), "");
  await page.setViewportSize(mobileSize);
  await verifyComposerBounds();
  const mobileHistory = dialog.getByRole("button", {name:"历史会话", exact:true});
  await mobileHistory.click();
  await dialog.getByRole("button", {name:"收起历史会话"}).waitFor();
  await page.keyboard.press("Escape");
  await input.waitFor();
  assert.equal(await mobileHistory.getAttribute("aria-expanded"), "false", "Escape closes the drawer while keeping the dialog open");
  await mobileHistory.click();
  const recent = sessionList.getByRole("button", {name:/做完表征后执行模型节点/});
  await recent.waitFor();
  const row = await recent.boundingBox();
  assert.ok(row.x >= 0 && row.x + row.width <= mobileSize.width, "session row fits the mobile viewport");
  await recent.click();
  await dialog.getByText("在刚才流程的末尾加审批", {exact:true}).waitFor();
  await dialog.getByText("工具调用回执（1）").first().click();
  await dialog.getByText("tool-call-1", {exact:true}).first().waitFor();
  await verifyComposerBounds();
  await memoryButton.click();
  page.once("dialog", dialog => dialog.accept());
  await dialog.getByRole("button", {name:"忘记"}).click();
  await record.waitFor({state:"detached"});
  await backToChat.click();
  await mobileHistory.click();
  page.once("dialog", dialog => dialog.accept());
  await dialog.getByRole("button", {name:"删除会话"}).click();
  await recent.waitFor({state:"detached"});
  await dialog.getByRole("button", {name:"关闭"}).click();
  assert.equal(await label.inputValue(), "未保存的实验节点");
  assert.equal(fixture.drafts[0].revision, 1);
  assert.deepEqual(fixture.calls.filter(call => call.method !== "GET").map(call => call.path), ["/workflows"]);

  changeNote("draft", "remember", {text:"其他编排会话的备注"}, randomUUID());
  changeNote("execution:preview-run", "remember", {text:"本轮 XRD 校验备注", session_id:"run-session"}, randomUUID());
  const detail = await context.newPage();
  detail.on("pageerror", error => errors.push(error.message));
  await detail.goto(base + "?run_id=preview-run");
  assert.equal(await detail.getByRole("link", {name:"助手配置"}).getAttribute("href"), "/?view=assistant-settings");
  await detail.getByRole("button", {name:"记忆备注", exact:true}).click();
  const runRecord = detail.locator("article.assistant-memory-record");
  await runRecord.getByText("本轮 XRD 校验备注", {exact:true}).waitFor();
  assert.equal(await detail.getByText("其他编排会话的备注", {exact:true}).count(), 0);
  await runRecord.getByRole("button", {name:"证据详情"}).click();
  await runRecord.getByRole("heading", {name:"证据详情"}).waitFor();
  assert.equal(requests.filter(item => item.path === "memories/detail").at(-1).scope, "execution:preview-run");
  await detail.getByRole("button", {name:"返回对话"}).click();
  await detail.locator(".chat-suggestions button").first().click();
  assert.ok(await detail.getByLabel("关于本次运行的问题").inputValue());
  await detail.getByRole("button", {name:"分析本次运行"}).click();
  await detail.getByLabel("对话记录", {exact:true}).getByText("等待表征完成。", {exact:true}).waitFor();
  assert.equal(await detail.getByText("等待表征完成。", {exact:true}).count(), 1);
  await detail.getByRole("link", {name:"查看 XRD 数据包"}).click();
  assert.equal(new URL(detail.url()).hash, "#execution-package-fixture-package");
  await detail.getByRole("button", {name:"查看 XRD 节点"}).click();
  await detail.getByRole("heading", {name:"XRD表征结构 · 节点实例"}).waitFor();
  await detail.getByText("流程实例 preview-run", {exact:false}).waitFor();
  const landscape = await context.newPage();
  landscape.on("pageerror", error => errors.push(error.message));
  await landscape.setViewportSize({width:740, height:360});
  await landscape.route("**/workflow-assistant/sessions?*", route => route.fulfill({
    status:503, json:{detail:"请在助手配置页设置 PostgreSQL 目标库。"},
  }));
  await landscape.goto(base + "?view=workflow-builder&workflow_id=current");
  await landscape.getByRole("button", {name:"AI 编排助手"}).click();
  const landscapeDialog = landscape.getByRole("dialog");
  await landscapeDialog.getByRole("alert").waitFor();
  await verifyComposerBounds(landscapeDialog);
  assert.deepEqual(errors, []);
  console.log("Verified desktop and mobile chat, pending and retry, receipts, draft isolation, diagnosis evidence, memory lifecycle, audit and conflicts.");
} finally {
  await browser.close();
}
