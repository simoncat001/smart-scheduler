import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { randomUUID } from "node:crypto";
import { BrowserFixture, ellipsometerGraph } from "./fixtures/workflow-browser.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const base = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5174/";
const browser = await chromium.launch({headless:true, channel:process.env.PLAYWRIGHT_CHANNEL || "chrome"});
try {
  const page = await browser.newPage({viewport:{width:1440, height:960}});
  const fixture = new BrowserFixture();
  const session = randomUUID(), turns = [], requests = [], errors = [];
  page.setDefaultTimeout(6000);
  page.on("pageerror", err => errors.push(err.message));
  const scripts = [];
  page.on("request", request => {
    if (request.resourceType() === "script") scripts.push(new URL(request.url()).pathname);
  });
  await page.route("**/api/**", route => fixture.handle(route));
  await page.route("**/workflow-assistant/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/draft")) {
      const body = route.request().postDataJSON();
      requests.push(body);
      const graph = body.base_graph.nodes.length ? structuredClone(body.base_graph) : ellipsometerGraph();
      if (body.base_graph.nodes.length) graph.nodes[0].label = "确认椭偏测量";
      turns.push({question:body.prompt, answer:"已更新画布建议 " + requests.length, tool_receipts:[]});
      return route.fulfill({json:{graph, session_id:session, summary:turns.at(-1).answer, issues:[]}});
    }
    assert.equal(url.searchParams.get("scope"), "draft:" + fixture.drafts[0].id);
    if (url.pathname.endsWith("/sessions")) return route.fulfill({json:{sessions:turns.length ? [{session_id:session}] : []}});
    assert.ok(url.pathname.endsWith("/sessions/" + session));
    return route.fulfill({json:{turns, session_id:session}});
  });
  const btn = name => page.getByRole("button", {name, exact:true});
  const field = page.getByLabel("草稿修改要求");
  await page.goto(base);
  await page.getByLabel("实验需求").fill("编排椭偏测量和解析");
  assert.ok(!scripts.some(path => /\/(workflow-builder|flow-monitor-panel|dynamic-flow-panel|analysis-result)[.-]/.test(path)),
    "home loaded editor or monitor code");
  await btn("新建会话").click();
  await field.waitFor();
  assert.ok(scripts.some(path => /\/workflow-builder[.-]/.test(path)), "editor was not loaded on demand");
  assert.equal(await field.inputValue(), "编排椭偏测量和解析");
  const draft = fixture.drafts[0];
  const editorUrl = page.url();
  assert.equal(draft.graph.nodes.length, 0);
  assert.equal(requests.length, 0);
  await btn("生成预览").click();
  await page.locator('.wf-node[data-change="新增"]').first().waitFor();
  assert.equal(await btn("保存").isDisabled(), true);
  assert.equal(draft.graph.nodes.length, 0);
  await page.reload();
  await btn("应用到草稿").waitFor();
  assert.equal(page.url(), editorUrl);
  await btn("应用到草稿").click();
  await page.getByText("未保存", {exact:false}).first().waitFor();
  assert.equal(draft.graph.nodes.length, 0);
  await btn("保存").click();
  await page.getByText("流程已保存 · 修订 2").waitFor();
  assert.equal(draft.graph.nodes.length, 2);
  await page.getByLabel("执行节点 ID").fill("manual-lab");
  await field.fill("把第一个节点改名");
  await btn("生成预览").click();
  await page.locator('.wf-node[data-change="修改"]').waitFor();
  assert.equal(await page.locator(".wf-preview-edits dt").first().textContent(), "节点名称");
  assert.equal(await page.locator(".wf-preview-edits ins").first().textContent(), "确认椭偏测量");
  const request = requests.at(-1);
  assert.equal(request.base_graph.nodes[0].executor.gateway_id, "manual-lab");
  assert.equal(request.workflow_id, draft.id);
  assert.equal(request.session_id, session);
  await btn("放弃预览").click();
  assert.equal(await page.getByLabel("执行节点 ID").inputValue(), "manual-lab");
  assert.notEqual(draft.graph.nodes[0].executor.gateway_id, "manual-lab");
  await field.fill("把第一个节点改名");
  await btn("生成预览").click();
  await btn("应用到草稿").click();
  await btn("保存").click();
  await page.getByText("流程已保存 · 修订 3").waitFor();
  await page.setViewportSize({width:390,height:844});
  await page.reload();
  await page.getByText(turns.at(-1).answer, {exact:true}).waitFor();
  assert.equal(await page.locator(".wf-node-title").first().textContent(), "确认椭偏测量");
  assert.equal(await page.getByLabel("执行节点 ID").inputValue(), "manual-lab");
  assert.equal(await btn("应用到草稿").count(), 0);
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await page.getByRole("link", {name:"返回会话主页"}).click();
  await page.getByRole("link", {name:/编排椭偏测量和解析/}).click();
  await page.getByText(turns.at(-1).answer, {exact:true}).waitFor();
  assert.equal(page.url(), editorUrl);
  assert.equal(fixture.testCommands.length, 0);
  assert.deepEqual(errors, []);
  console.log("草稿会话端到端通过：新建、未发送需求、预览刷新、手动更改、放弃、应用、保存、手机端恢复和主页继续编辑。");
} finally {
  await browser.close();
}
