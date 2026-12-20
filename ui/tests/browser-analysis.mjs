import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { saveScreenshot } from "./fixtures/browser-output.js";
import { BrowserFixture, ellipsometerGraph } from "./fixtures/workflow-browser.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const base = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5195/";
const browser = await chromium.launch({ headless: true, channel: process.env.PLAYWRIGHT_CHANNEL || "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
page.setDefaultTimeout(10000);
const fixture = new BrowserFixture();
const graph = ellipsometerGraph();
fixture.drafts = [{ id: "analysis-demo", name: "数据分析流程", revision: 1, graph }];
const rows = [{ sample: "A", time: 1, value: -3 }, { sample: "B", time: 2, value: 0 }, { sample: "C", time: 3, value: 7 }];
const result = { summary: "测量值由 -3 上升至 7。<img src=x onerror=alert(1)>", visualizations: [
  ...["line", "bar", "scatter"].map(type => ({ type, title: type + " 测量对比", source: "/inputs/data/rows", x: "time", y: ["value"], data: rows })),
  { type: "table", title: "样品数据", source: "/inputs/data/rows", columns: ["sample", "value"], data: rows },
  { type: "metric", title: "零值指标", source: "/inputs/data/zero", data: 0 },
] };
const originalHandle = fixture.handle.bind(fixture);
fixture.handle = async route => {
  const path = new URL(route.request().url()).pathname;
  if (path === "/api/v1/workflow-assistant/sessions") return route.fulfill({ status: 200, json: { sessions: [] } });
  if (path.endsWith("/workflow/nodes/job-inference_analysis")) return route.fulfill({ status: 200, json: {
    run_id: "preview-run", node_id: "inference_analysis", node_run_id: "job-inference_analysis", version: 1, status: "completed", outputs: { result },
    created_at: "2026-12-02T00:00:00Z", current_attempt: 1,
    attempts: [{ attempt_id: "analysis-attempt", attempt: 1, command_id: "local-analysis", status: "completed", inputs: { data: { rows, zero: 0 } }, outputs: { result }, config: { instruction: "分析测量趋势" } }],
  } });
  return originalHandle(route);
};
await fixture.install(page);
const errors = [];
page.on("pageerror", error => errors.push(error.message));
page.on("dialog", dialog => dialog.accept());
const button = name => page.getByRole("button", { name, exact: true });
const overflowFree = async () => assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), "page overflows horizontally");

try {
  await page.goto(base + "?view=workflow-builder&workflow_id=analysis-demo");
  await page.locator(".wf-library-item").filter({ hasText: "推理分析" }).click();
  await page.getByLabel("分析要求", { exact: true }).fill("分析测量趋势，选择图表并展示原始数据");
  await page.getByText("添加连线", { exact: true }).click();
  await page.locator("label.wf-field").filter({ hasText: /^源节点/ }).locator("select").selectOption("parse");
  await page.locator("label.wf-field").filter({ hasText: /^输出端口/ }).locator("select").selectOption("result");
  await page.locator("label.wf-field").filter({ hasText: /^目标节点/ }).locator("select").selectOption("inference_analysis");
  await page.locator("label.wf-field").filter({ hasText: /^输入端口/ }).locator("select").selectOption("data");
  await button("连接").click();
  await button("保存").click();
  await page.locator(".wf-notice").filter({ hasText: "流程已保存" }).waitFor();
  const saved = fixture.drafts[0].graph;
  const analysis = saved.nodes.find(node => node.type === "inference_analysis");
  assert.equal(analysis.config.instruction, "分析测量趋势，选择图表并展示原始数据");
  assert.equal(analysis.executor, null);
  assert.equal(analysis.retry_policy.max_attempts, 3);
  assert.ok(saved.edges.some(edge => edge.source === "parse" && edge.target === analysis.id && edge.target_port === "data"));
  await page.reload();
  await page.locator('.vue-flow__node[data-id="inference_analysis"]').click();
  assert.equal(await page.getByLabel("分析要求", { exact: true }).inputValue(), analysis.config.instruction);
  await button("发布").click();
  await page.locator(".wf-notice").filter({ hasText: "已发布 V1" }).waitFor();
  await saveScreenshot(page, "analysis-builder.png");

  fixture.graph = structuredClone(saved); fixture.mode = "workflow"; fixture.runStatus = "completed";
  fixture.states = Object.fromEntries(saved.nodes.map(node => [node.id, { status: "completed", attempt: 1, outputs: node.type === "inference_analysis" ? { result } : {} }]));
  await page.goto(base + "?run_id=preview-run");
  await page.locator('.vue-flow__node[data-id="inference_analysis"]').click();
  const dialog = page.getByRole("dialog", { name: "推理分析", exact: true });
  await dialog.locator(".analysis-view").first().waitFor();
  assert.equal(await dialog.locator(".analysis-view").count(), 5);
  assert.equal(await dialog.locator("svg.analysis-chart").count(), 3);
  assert.equal(await dialog.locator(".analysis-chart rect").count(), 3);
  assert.equal(await dialog.locator('[data-visualization="scatter"] circle').count(), 3);
  assert.equal(await dialog.locator(".analysis-metric").innerText(), "0");
  assert.equal(await dialog.locator(".analysis-summary img").count(), 0, "model text must remain inert");
  await dialog.locator('[data-visualization="line"] summary').click();
  assert.match(await dialog.locator('[data-visualization="line"] table').innerText(), /-3/);
  await overflowFree();
  await saveScreenshot(page, "analysis-results-desktop.png");
  await page.setViewportSize({ width: 390, height: 844 }); await overflowFree();
  assert.ok(await dialog.locator(".analysis-chart-wrap").first().evaluate(element => element.scrollWidth > element.clientWidth), "mobile chart scrolls internally so axis labels remain readable");
  await saveScreenshot(page, "analysis-results-mobile.png");
  await button("查看完整执行记录 →").click();
  const detail = page.getByRole("region", { name: "节点实例详情" });
  await detail.locator(".analysis-view").first().waitFor();
  assert.equal(await detail.locator(".analysis-result").count(), 2, "current and attempt results both render");
  assert.equal(await detail.locator(".analysis-view").count(), 10);
  await overflowFree();
  assert.deepEqual(errors, []);
  assert.ok(!fixture.calls.some(call => call.path.includes("/trigger") || call.path === "/engine/tick"));
  console.log("PASS: inference analysis authoring, connecting, save/reload/publish; five model-selected visualizations; inert model text; desktop/mobile; current and historical attempt results. All APIs mocked.");
} catch (error) {
  await saveScreenshot(page, "analysis-failure.png");
  console.error({ errors, text: (await page.locator("body").innerText()).slice(-3000) });
  throw error;
} finally { await browser.close(); }
