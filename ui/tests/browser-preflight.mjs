import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { saveScreenshot } from "./fixtures/browser-output.js";
import { BrowserFixture } from "./fixtures/workflow-browser.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const base = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5175/";
const browser = await chromium.launch({ headless: true, channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 980 } });
page.setDefaultTimeout(6000);
const fixture = new BrowserFixture();
const calls = [], errors = [];
page.on("pageerror", error => errors.push(error.message));
await fixture.install(page);
await page.route("**/api/v1/planning/preflight", route => {
  const body = route.request().postDataJSON();
  calls.push(body);
  const delay = body.delay_minutes;
  const nodes = body.graph.nodes.map((node, index) => ({
    id: node.id, name: node.label, start: 60 + index * 60, end: 120 + index * 60, duration: 60,
    resource_name: index ? null : "椭偏仪 01", resource_id: index ? null : "ellipsometer",
    kind: node.executor.kind, source: index ? "timeout" : "history", samples: index ? 0 : 12,
    wait: index ? 0 : 60 - delay,
  }));
  return route.fulfill({ json: {
    anchor: "2026-12-18T08:00:00+08:00", nodes, managed: 1, unmanaged: 0, end: 180, waiting: 60 - delay,
    delay_minutes: delay, impact: [], suggestion: delay ? null : { delay_minutes: 60, end: 180, waiting: 0 },
  } });
});
const button = name => page.getByRole("button", { name, exact: true });
try {
  await page.goto(base + "?view=workflow-builder");
  await page.locator('.vue-flow__node[data-id="experiment"]').click();
  await page.getByLabel("节点名称", { exact: true }).fill("薄膜角度扫描");
  await button("排程预演").click();
  const dialog = page.getByRole("dialog", { name: "排程预演" });
  await dialog.getByText("薄膜角度扫描", { exact: true }).waitFor();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].graph.nodes[0].label, "薄膜角度扫描");
  assert.equal(calls[0].delay_minutes, 0);
  assert.match(await dialog.innerText(), /11:00/);
  await saveScreenshot(page, "preflight.png", { fullPage: false });
  await button("按建议时间预演").click();
  await dialog.getByText("0 分钟", { exact: true }).first().waitFor();
  assert.equal(calls[1].delay_minutes, 60);
  await page.setViewportSize({ width: 390, height: 844 });
  assert.ok(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth + 1));
  await saveScreenshot(page, "preflight-mobile.png", { fullPage: false });
  await button("定位 椭偏仪数据解析").click();
  await dialog.waitFor({ state: "hidden" });
  assert.equal(await page.getByLabel("节点名称", { exact: true }).inputValue(), "椭偏仪数据解析");
  assert.equal(fixture.calls.filter(c => c.method !== "GET" && c.path.startsWith("/workflows")).length, 0);
  assert.deepEqual(errors, []);
  console.log("Unsaved graph, read-only preflight, alternate start, navigation and mobile layout passed.");
} finally {
  await browser.close();
}
