import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { saveScreenshot } from "./fixtures/browser-output.js";
import { BrowserFixture } from "./fixtures/workflow-browser.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const url = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5174/";
const browser = await chromium.launch({ headless: true, channel: process.env.PLAYWRIGHT_CHANNEL || "chrome" });
const context = await browser.newContext({ viewport: { width: 2048, height: 1230 } });
const page = await context.newPage();
const fixture = new BrowserFixture();
const gate = fixture.graph.nodes.find(node => node.id === "gate");
fixture.graph.nodes.push({ ...structuredClone(gate), id: "model_inference", type: "model_inference", label: "历史材料推理",
  config: { model_id: "legacy-materials", model_version: "previous" }, outputs: {},
  executor: { kind: "compute", gateway_id: "model-worker", adapter_id: "kafka_gateway" } });
fixture.graph.positions.model_inference = { x: 1456, y: 320 };
fixture.graph.decision_node_id = "model_inference";
for (const port of Object.keys(gate.outputs)) {
  fixture.graph.edges.push({ source: "gate", target: "model_inference", source_port: port, target_port: port });
}
fixture.drafts.push({ id: "layout-regression-draft", name: "布局回归材料流程", revision: 1, graph: fixture.graph });
const errors = [];
page.on("pageerror", error => errors.push(error.message));
page.on("dialog", dialog => dialog.accept());
await fixture.install(page);

const node = id => page.locator(`.vue-flow__node[data-id="${id}"]`);
const command = name => page.getByRole("button", { name, exact: true });
const bounds = () => page.evaluate(() => Object.fromEntries([
  ".hero-dashboard", ".dashboard-sidebar", ".dashboard-center", ".flow-graph-root",
].map(selector => { const r = document.querySelector(selector).getBoundingClientRect(); return [selector, { x: r.x, y: r.y, width: r.width, height: r.height }]; })));
async function fitted(selector) {
  await page.waitForFunction(selector => {
    const canvas = document.querySelector(selector)?.getBoundingClientRect();
    const nodes = [...document.querySelectorAll(`${selector} .wf-node`)];
    return canvas && nodes.length && nodes.every(node => { const r = node.getBoundingClientRect(); return r.x >= canvas.x - 1 && r.right <= canvas.right + 1 && r.y >= canvas.y - 1 && r.bottom <= canvas.bottom + 1; });
  }, selector, { timeout: 8000 });
}
async function notice(text) { await page.waitForFunction(text => document.querySelector(".wf-notice")?.textContent.includes(text), text); }
async function overflowFree() { assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1), "page overflows horizontally"); }

try {
  await page.goto(url + "?view=dashboard"); await page.waitForSelector(".stage-card");
  await page.waitForSelector(".flow-graph-root");
  const legacyBounds = await bounds();
  const header = legacyBounds[".hero-dashboard"];
  const sidebar = legacyBounds[".dashboard-sidebar"];
  const graph = legacyBounds[".flow-graph-root"];
  assert.equal(graph.x, sidebar.x + sidebar.width);
  assert.equal(graph.x + graph.width, header.x + header.width);
  assert.equal(graph.y, sidebar.y);
  assert.equal(await page.getByRole("link", { name: "打开流程编排" }).locator("svg").count(), 1);
  await page.waitForSelector(".flow-graph-node.node-gate");
  assert.equal(await page.locator(".flow-graph-node").count(), 5);
  assert.equal(await page.getByText("执行进度 25%").count(), 1);
  assert.ok(!fixture.calls.some(call => ["/recommendations", "/mat-model/space"].includes(call.path)));
  await saveScreenshot(page, "phase7-home-after.png");
  await page.getByRole("link", { name: "打开流程编排" }).click(); await page.waitForSelector(".wf-node");
  await fitted(".wf-editor-canvas");
  assert.equal(await page.evaluate(() => document.querySelector("#app").__vue_app__._instance.proxy.refreshTimer), null);
  assert.equal(fixture.calls.filter(call => call.path === "/executions").length, 2, "builder starts dashboard polling");
  assert.equal(await page.locator(".wf-library-item").filter({ hasText: /model_inference|外部模型推理/ }).count(), 0);
  assert.equal(await page.getByLabel("闭环决策节点").count(), 0);
  await node("model_inference").click();
  assert.ok(await page.getByText("历史材料推理", { exact: true }).isVisible());
  assert.ok(await command("复制节点").isDisabled());
  await command("删除选中项").click();
  await node("xrd").click(); await command("复制节点").click();
  assert.equal(await page.locator(".wf-node").count(), 6);
  await command("删除选中项").click(); assert.equal(await page.locator(".wf-node").count(), 5);
  await page.locator(".wf-library-item").filter({ hasText: "人工审批" }).click();
  await page.getByText("高级：端口与输入常量", { exact: true }).click();
  await page.getByLabel("输入端口 JSON").fill('{"sample":{"schema":{"type":"object","minProperties":1},"required":true}}');
  await command("应用配置").click();
  await command("适应画布").click(); await fitted(".wf-editor-canvas");
  const approvalTitle = node("manual_approval").locator(".wf-node-title");
  await approvalTitle.click({ trial: true });
  const draggable = await approvalTitle.boundingBox();
  await page.mouse.move(draggable.x + draggable.width / 2, draggable.y + draggable.height / 2); await page.mouse.down();
  await page.mouse.move(draggable.x + draggable.width / 2 + 60, draggable.y + draggable.height / 2 + 160, { steps: 12 }); await page.mouse.up();
  const start = await node("magnetron_sputtering").locator('[data-handleid="output:sample"]').boundingBox();
  const end = await node("manual_approval").locator('[data-handleid="input:sample"]').boundingBox();
  await page.mouse.move(start.x + start.width / 2, start.y + start.height / 2); await page.mouse.down();
  await page.mouse.move(end.x + end.width / 2, end.y + end.height / 2, { steps: 18 }); await page.mouse.up();
  await page.waitForFunction(() => document.querySelectorAll(".vue-flow__edge").length === 7);
  await command("保存").click(); await notice("流程已保存");
  assert.equal(fixture.drafts.length, 1);
  assert.ok(fixture.drafts[0].graph.edges.some(edge => edge.target === "manual_approval" && edge.target_port === "sample" && edge.source_port === "sample"));
  assert.ok(fixture.drafts[0].graph.positions.manual_approval.x > 460 && fixture.drafts[0].graph.positions.manual_approval.y > 330, "node drag position was not persisted");
  assert.ok(!fixture.drafts[0].graph.nodes.some(node => node.type === "model_inference"));
  assert.equal(fixture.drafts[0].graph.decision_node_id, undefined);
  const savedId = fixture.drafts[0].id;
  await page.reload(); await page.waitForSelector('.vue-flow__node[data-id="manual_approval"]');
  assert.equal(await page.locator(".wf-node").count(), 6);
  assert.equal(fixture.drafts[0].id, savedId);
  await node("manual_approval").click();
  await page.getByText("高级：配置 JSON", { exact: true }).click();
  await page.getByLabel("配置 JSON").fill("{");
  const requestCount = fixture.calls.filter(call => call.method !== "GET").length;
  await command("保存").click(); await notice("JSON");
  assert.equal(fixture.calls.filter(call => call.method !== "GET").length, requestCount, "invalid config was sent");
  await page.getByLabel("配置 JSON").fill("{}"); await command("应用配置").click();
  await command("保存").click(); await notice("流程已保存");
  await command("校验").click(); await notice("校验通过");
  await command("发布").click(); await notice("已发布 V1");
  assert.ok(await command("保存").isDisabled());
  const published = JSON.stringify(fixture.versions[0].graph);
  await page.getByText("高级：周期调度与参数覆盖", {exact:true}).click();
  await page.getByLabel("调度", { exact: true }).selectOption("preview-schedule");
  await command("绑定所选版本").click(); await notice("未触发执行");
  assert.equal(fixture.binding.workflow_version_id, fixture.versions[0].id);
  await page.getByText("历史快照", {exact:true}).click();
  await page.getByLabel("流程版本").selectOption(""); await node("manual_approval").click();
  await page.getByLabel("节点名称", { exact: true }).fill("本地未保存审批");
  fixture.drafts[0].revision += 1;
  await command("保存").click(); await notice("保存冲突");
  assert.equal(await page.getByLabel("节点名称", { exact: true }).inputValue(), "本地未保存审批");
  assert.equal(JSON.stringify(fixture.versions[0].graph), published);
  await page.getByRole("button", { name: "切换浅色和深色主题" }).click();
  assert.equal(await page.locator("body").getAttribute("class"), "theme-dark");
  await saveScreenshot(page, "phase7-builder-dark.png");
  await page.setViewportSize({ width: 390, height: 844 }); await overflowFree();
  await command("适应画布").click(); await fitted(".wf-editor-canvas");
  await saveScreenshot(page, "phase7-builder-mobile.png");

  fixture.mode = "workflow";
  const approval = JSON.parse(published).nodes.find(n => n.id === "manual_approval");
  fixture.graph.nodes.push(approval); fixture.graph.positions.manual_approval = { x: 1042, y: 540 };
  fixture.states.manual_approval = { status: "waiting_approval" };
  await page.setViewportSize({ width: 2048, height: 1230 }); await page.goto(url + "?view=dashboard");
  await page.waitForSelector(".wf-runtime-root"); await fitted(".wf-runtime-viewport");
  assert.deepEqual(await bounds(), legacyBounds);
  assert.equal(await page.locator(".stage-state-badge").filter({ hasText: /^待上传$/ }).count(), 3);
  assert.equal(await node("model_inference").locator(".wf-node-state").innerText(), "等待依赖");
  assert.ok(await page.evaluate(() => { const el = document.querySelector(".workflow-stages"); return el.scrollHeight > el.clientHeight && el.clientHeight === 680; }));
  await saveScreenshot(page, "phase7-runtime-dark.png");
  await command("放大流程图").click();
  await page.waitForTimeout(300);
  const transform = await page.locator(".wf-runtime-root .vue-flow__transformationpane").getAttribute("style");
  fixture.states.xrd = { status: "completed", attempt: 1, outputs: { result: { phase: "bcc" } } };
  await page.evaluate(() => document.querySelector("#app").__vue_app__._instance.proxy.refreshDashboard());
  assert.equal(await node("xrd").locator(".wf-node-state").innerText(), "已完成");
  assert.equal(await node("eds").locator(".wf-node-state").innerText(), "待上传");
  assert.equal(await page.locator(".wf-runtime-root .vue-flow__transformationpane").getAttribute("style"), transform);
  await command("适应流程图画布").click(); await fitted(".wf-runtime-viewport");
  await node("manual_approval").click(); await page.getByLabel("操作人", { exact: true }).fill("browser-operator"); await page.getByLabel("原因", { exact: true }).fill("isolated UI test");
  fixture.failOperationOnce = true; await command("确认审批").click();
  await page.waitForFunction(() => document.querySelector(".wf-dialog")?.textContent.includes("temporary service failure"));
  await command("确认审批").click();
  await page.waitForFunction(() => document.querySelector(".wf-dialog")?.textContent.includes("操作已记录"));
  const operations = fixture.calls.filter(call => call.path.endsWith("/operations"));
  assert.equal(operations.length, 2); assert.deepEqual(operations[0].body, operations[1].body);
  assert.equal(operations[0].body.attempt, undefined);
  await command("关闭节点详情").click();
  fixture.states.manual_approval = { status: "skipped" };
  await page.evaluate(() => document.querySelector("#app").__vue_app__._instance.proxy.refreshDashboard());
  assert.equal(await page.evaluate(() => document.querySelector("#app").__vue_app__._instance.proxy.currentRoundProgress.percent), 33, "skipped nodes must not count as unfinished progress");
  await page.getByRole("button", { name: "切换浅色和深色主题" }).click();
  await saveScreenshot(page, "phase7-runtime-light.png");
  await page.setViewportSize({ width: 390, height: 844 }); await overflowFree();
  await command("适应流程图画布").click(); await fitted(".wf-runtime-viewport");
  assert.ok(await page.evaluate(() => {
    const heading = document.querySelector(".hero-copy h1"); const range = document.createRange(); range.selectNodeContents(heading);
    const h = range.getBoundingClientRect(), t = document.querySelector(".theme-toggle").getBoundingClientRect();
    return h.right <= t.left || h.bottom <= t.top || h.top >= t.bottom;
  }), "mobile heading overlaps theme switch");
  await saveScreenshot(page, "phase7-runtime-mobile.png");
  await page.goto(`${url}?run_id=preview-run`); await page.waitForSelector(".wf-runtime-root");
  assert.equal(await page.locator(".wf-node").count(), 7);
  await page.goto(`${url}?view=workflow-builder`);
  await command("椭偏仪测试流程").click();
  await page.waitForSelector('.vue-flow__node[data-id="experiment"]');
  assert.equal(await page.locator(".wf-node").count(), 2);
  assert.equal(await page.getByLabel("消息协议").inputValue(), "2");
  await node("parse").click();
  await page.getByLabel("执行节点 ID").fill("ellipsometer-parser-02");
  await command("保存").click(); await notice("流程已保存");
  assert.equal(fixture.drafts.at(-1).graph.messaging_version, 2);
  assert.equal(fixture.drafts.at(-1).graph.nodes[1].executor.gateway_id, "ellipsometer-parser-02");
  await command("发布").click(); await notice("已发布 V1");
  assert.ok(await page.getByLabel("消息协议").isDisabled());
  assert.equal(fixture.versions.at(-1).graph.messaging_version, 2);
  await saveScreenshot(page, "business-builder-mobile.png");

  await page.goto(url + "?view=dashboard");
  await page.getByLabel("调度名称").fill("定期巡检");
  await page.getByLabel("派发目标").fill("test/inspection");
  await page.getByLabel("调度间隔（秒）").fill("60");
  await command("创建调度").click();
  await page.getByText(/调度已创建，首次派发计划在/).waitFor();
  assert.deepEqual(fixture.calls.find(call => call.path === "/schedules" && call.method === "POST").body, {
    name: "定期巡检", target: "test/inspection", base_interval_seconds: 60,
    start_in_seconds: 60, retry_delay_seconds: 30,
  });
  await overflowFree();
  assert.deepEqual(errors, []);
  assert.ok(!fixture.calls.some(call => call.path.endsWith("/trigger") || call.path === "/engine/tick"));
  console.log("Browser checks passed: dashboard layout, scheduling, typed drag/connect, CRUD/reload, publish/bind, conflict preservation, themes, mobile, runtime updates, V2 template/binding/readonly protocol, operation idempotency, detail view, no hardware calls.");
} catch (error) {
  await saveScreenshot(page, "phase7-browser-failure.png");
  console.error({ errors, body: (await page.locator("body").innerText()).slice(0,1800) });
  throw error;
} finally { await browser.close(); }
