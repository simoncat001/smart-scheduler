import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { BrowserFixture } from "./fixtures/workflow-browser.js";

const url = process.env.WORKFLOW_PREVIEW_URL;
assert.ok(url, "Set WORKFLOW_PREVIEW_URL to the LAN HTTP page to verify");
const { chromium } = createRequire(import.meta.url)("playwright");
const browser = await chromium.launch({ headless: true, channel: "chrome" });
const page = await browser.newPage();
const fixture = new BrowserFixture();
const errors = [];
page.on("pageerror", error => errors.push(error.message));
page.on("dialog", dialog => dialog.accept());
// Every business API is intercepted; the real server only serves HTML/assets.
await fixture.install(page);
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
try {
  await page.goto(new URL("/?view=workflow-builder", url).href);
  await page.waitForSelector('.vue-flow__node[data-id="experiment"]');
  const capabilities = await page.evaluate(() => ({ secure: isSecureContext,
    randomUUID: typeof crypto.randomUUID, getRandomValues: typeof crypto.getRandomValues }));
  assert.deepEqual(capabilities, { secure: false, randomUUID: "undefined", getRandomValues: "function" });
  fixture.failTestStartOnce = true;
  await page.getByRole("button", { name: "运行当前流程" }).click();
  await page.waitForFunction(() => document.querySelector(".wf-notice")?.textContent.includes("模拟响应丢失"));
  await page.reload();
  await page.waitForSelector('.vue-flow__node[data-id="experiment"]');
  await page.getByRole("button", { name: "运行当前流程" }).click();
  await page.waitForURL("**run_id=preview-run");
  const starts = fixture.calls.filter(call => call.method === "POST" && call.path === `/workflows/${fixture.workflowId}/runs`);
  assert.equal(starts.length, 2);
  assert.match(starts[0].body.request_id, uuid);
  assert.deepEqual(starts[0].body, starts[1].body);
  assert.equal(fixture.graph.nodes.find(node => node.id === "experiment").executor.gateway_id, "ellipsometer-01");
  assert.equal(fixture.testRequests.size, 1);

  await page.locator('.vue-flow__node[data-id="experiment"]').click();
  await page.getByLabel("操作人").fill("HTTP browser test");
  await page.getByLabel("原因").fill("fixture cancellation");
  fixture.failOperationOnce = true;
  await page.getByRole("button", { name: "请求取消" }).click();
  await page.waitForFunction(() => document.querySelector('[role="status"]')?.textContent.includes("temporary service failure"));
  await page.getByRole("button", { name: "请求取消" }).click();
  await page.waitForFunction(() => document.querySelector('[role="status"]')?.textContent.includes("操作已记录"));
  const operations = fixture.calls.filter(call => call.path.endsWith("/operations"));
  assert.equal(operations.length, 2);
  assert.match(operations[0].body.request_id, uuid);
  assert.deepEqual(operations[0].body, operations[1].body);
  assert.notEqual(operations[0].body.request_id, starts[0].body.request_id);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ url, capabilities, start_requests: starts.length,
    cancel_requests: operations.length, retry_ids_preserved: true,
    real_business_API_calls: 0, browser_errors: errors }));
} finally {
  await browser.close();
}
