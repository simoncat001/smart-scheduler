import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { saveScreenshot } from "./fixtures/browser-output.js";
import { BrowserFixture } from "./fixtures/workflow-browser.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const url = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5174/";
const browser = await chromium.launch({ headless: true, channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 2048, height: 1230 } });
page.setDefaultTimeout(15000);
page.setDefaultNavigationTimeout(15000);
const fixture = new BrowserFixture(); const errors = [];
page.on("pageerror", error => errors.push(error.message));
await fixture.install(page);
const node = id => page.locator(`.vue-flow__node[data-id="${id}"]`);
const start = () => page.getByRole("button", { name: "运行当前流程" }).click();
const refresh = () => page.evaluate(() => document.querySelector("#app").__vue_app__._instance.proxy.refreshExecutionDetail());
async function state(id, label) {
  await page.waitForFunction(({ id, label }) => document.querySelector(`.vue-flow__node[data-id="${id}"] .wf-node-state`)?.textContent === label, { id, label });
}
try {
  await page.goto(`${url}?view=workflow-builder`);
  await page.waitForSelector('.vue-flow__node[data-id="experiment"]');
  assert.equal(await page.locator(".wf-node").count(), 2);
  assert.equal(await page.locator('.wf-library-item').filter({ hasText: "数据采集" }).count(), 0);
  assert.equal(fixture.calls.filter(c => c.path.match(/^\/workflows\/[^/]+\/runs$/)).length, 0);
  await node("experiment").click(); await page.getByLabel("执行节点 ID").fill("ellipsometer-custom");
  await page.getByLabel("节点名称", { exact: true }).fill("本轮角度扫描");
  await page.getByRole("button", { name: /添加参数/ }).click();
  await page.getByLabel("运行时参数 参数名 1", { exact: true }).fill("angle");
  await page.getByLabel("运行时参数 类型 1", { exact: true }).selectOption("number");
  await page.getByLabel("运行时参数 值 1", { exact: true }).fill("73");
  fixture.failTestStartOnce = true; await start();
  await page.waitForFunction(() => document.querySelector(".wf-notice")?.textContent.includes("模拟响应丢失"));
  const failed = fixture.calls.find(c => c.path.match(/^\/workflows\/[^/]+\/runs$/)).body;
  assert.equal(fixture.drafts[0].graph.nodes[0].executor.gateway_id, "ellipsometer-custom");
  assert.equal(fixture.drafts[0].graph.nodes[0].label, "本轮角度扫描");
  assert.deepEqual(fixture.drafts[0].graph.nodes[0].runtime_params, { angle: 73 });
  await page.reload(); await page.waitForSelector('.vue-flow__node[data-id="experiment"]');
  assert.equal(await page.getByLabel("节点名称", { exact: true }).inputValue(), "本轮角度扫描");
  assert.equal(await page.getByLabel("运行时参数 值 1", { exact: true }).inputValue(), "73");
  await start(); await page.waitForURL("**run_id=preview-run");
  // Vue Flow mounts the wrapper before it measures and reveals the title.
  await node("experiment").locator(".wf-node-title").waitFor({ state: "visible" });
  assert.ok((await node("experiment").innerText()).includes("本轮角度扫描"));
  assert.deepEqual(fixture.graph.nodes[0].runtime_params, { angle: 73 });
  await state("experiment", "待实验开始"); await state("parse", "待解析开始");
  const attempts = fixture.calls.filter(c => c.path.match(/^\/workflows\/[^/]+\/runs$/));
  assert.equal(attempts.length, 2); assert.deepEqual(attempts[0].body, attempts[1].body);
  assert.equal(failed.request_id, attempts[1].body.request_id);
  assert.equal(fixture.testRequests.size, 1);
  for (const [status, label] of [["accepted", "已接收"], ["running", "实验进行中"], ["collecting", "数据采集中"]]) {
    fixture.advanceEllipsometer("experiment", status); await refresh(); await state("experiment", label);
    assert.deepEqual(fixture.testCommands, ["experiment.execute"]);
    await state("parse", "待解析开始");
  }
  await saveScreenshot(page, "ellipsometer-collecting-light.png");
  fixture.advanceEllipsometer("experiment", "completed"); await refresh(); await state("experiment", "已完成");
  assert.deepEqual(fixture.testCommands, ["experiment.execute", "data.parse"]);
  fixture.advanceEllipsometer("experiment", "completed");
  assert.equal(fixture.testCommands.length, 2);
  fixture.advanceEllipsometer("parse", "running"); await refresh(); await state("parse", "数据解析中");
  fixture.advanceEllipsometer("parse", "collecting"); await refresh(); await state("parse", "数据采集中");
  await page.getByRole("button", { name: "切换浅色和深色主题" }).click();
  await saveScreenshot(page, "ellipsometer-collecting-dark.png");
  await page.setViewportSize({ width: 390, height: 844 });
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
  await saveScreenshot(page, "ellipsometer-mobile.png");
  fixture.advanceEllipsometer("parse", "completed"); await refresh(); await state("parse", "已完成");
  assert.equal(fixture.runStatus, "completed"); assert.equal(fixture.schedule.status, "paused");
  assert.equal(fixture.testCommands.length, 2);
  assert.deepEqual(errors, []);
  assert.ok(!fixture.calls.some(c => c.path.includes("/trigger") || c.path === "/engine/tick"));
  console.log("Ellipsometer browser checks passed: exactly2 nodes, explicit start only, durable request retry after reload, collection states, serial release, completion, themes/mobile, no hardware calls.");
} catch (error) {
  await saveScreenshot(page, "ellipsometer-failure.png");
  console.error({ errors, body: (await page.locator("body").innerText()).slice(0,1600) }); throw error;
} finally { await browser.close(); }
