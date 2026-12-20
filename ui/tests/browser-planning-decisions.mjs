import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { saveScreenshot } from "./fixtures/browser-output.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const base = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5175/";
const browser = await chromium.launch({ headless: true, channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 950 }, timezoneId: "America/New_York" });
page.setDefaultTimeout(6000);
const calls = [], errors = [];
page.on("pageerror", error => errors.push(error.message));
let revision = "a", hold, release, empty = false;
const anchor = "2026-12-31T15:50:00Z";
const device = { id: "xrd", name: "XRD", status: "busy", configured_status: "available", capacity: 2,
  available: [null, 0], active: [], gateway_id: "gw", adapter_id: "adapter", instrument_code: "xrd", managed: true };
const jobs = ["镀膜", "复测"].map((name, index) => ({ id: "t" + index, run_id: "run-" + index,
  name, duration: 60, priority: 3, wait: 0, ready: 0, resource_ids: ["xrd"], samples: 12,
  duration_source: "history", high_duration: 80, deadline: index ? 90 : null, depends_on: [] }));
function plan(tasks, proposed) {
  const order = proposed ? [...tasks].reverse() : tasks;
  const entries = order.map((t, i) => ({ id: t.id, start: i * 60, end: (i + 1) * 60,
    slack: t.deadline == null ? null : t.deadline - (i + 1) * 60, earliest_end: 60, stress_end: (i + 1) * 80,
    slot: 2, resource_id: "xrd", reason: "按队列排入" }));
  const signals = proposed ? [] : [{ id: "t1", kind: "late", action: "deadline", reason: "调整顺序仍有机会赶上", minutes: 30 }];
  return { tasks, entries, blocked: [], run_estimates: [{ run_id: "run-1", end: 350, name: "薄膜表征", resource_delay: 35, reason: "后续排队预计增加 35 分钟" }],
    metrics: { wait_p95: 60, on_time: proposed ? 100 : 0, throughput: 2, makespan: 120, utilization: 8 },
    analysis: { signals, late: signals.length, fragile: 0, blocked: 0, mean_wait: 30, due: 1,
      bottleneck: { resource_id: "xrd", count: 2, minutes: 120, utilization: 8 } } };
}
function board(body) {
  const tasks = jobs.map(j => ({ ...j, ...body?.overrides.find(c => c.id === j.id) }));
  const current = plan(jobs, false);
  return { anchor, revision, mode: "live", alerts: [], tasks, resources: [device], current, truncated: false,
    plan: { ...plan(tasks, true), strategy: body?.strategy || "balanced", solver: "cp-sat", baseline: current },
    impact: { advanced: 1, delayed: 1, newly_blocked: 0, newly_late: 0, changes: [{ id: "t0", before: 0, after: 60 }] },
    ...(body && { token: "preview", intent: { overrides: [] }, expires_at: "2026-12-31T16:00:00Z" }) };
}
await page.route("**/api/**", async route => {
  const req = route.request(), path = new URL(req.url()).pathname.split("/").at(-1), body = req.postDataJSON();
  calls.push({ path, body });
  if (path === "board") {
    const data = board();
    if (empty) {
      data.tasks = data.resources = [];
      data.current = { ...plan([], false), run_estimates: [] };
    }
    return route.fulfill({ json: data });
  }
  if (path === "simulate") {
    if (hold) await hold;
    return route.fulfill({ json: board(body) });
  }
  if (path === "compare") {
    const options = ["balanced", "deadline", "flow"].map((strategy, index) => ({
      strategy, completed: 2, timely: index === 1 ? 1 : 0, mean_wait: 30, fragile: 0, blocked: 0,
      impact: { changes: [{ id: "t0", before: 0, after: 60 }], newly_blocked: 0, delayed: 1, newly_late: 0 },
    }));
    return route.fulfill({ json: { revision, anchor, options, due: 1, reference: options[0],
      recommendation: { strategy: "deadline", reason: "能够保住交期" } } });
  }
  if (path === "revision") return route.fulfill({ json: { revision, now: anchor } });
  if (path === "device-suggestions") return route.fulfill({ json: { suggestions: [
    { id: "eds", name: "EDS 表征", workflow_name: "薄膜工作流", gateway_id: "east", adapter_id: "sim", instrument_code: "eds" },
  ] } });
  errors.push(path);
  return route.fulfill({ status: 400, json: { detail: "Unexpected" } });
});
const button = name => page.getByRole("button", { name, exact: true });
const last = () => calls.filter(c => c.path === "simulate").at(-1).body;
async function shot(name) {
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
  await saveScreenshot(page, name + ".png");
}
try {
  await page.goto(base + "?view=planning");
  await button("当前队列").waitFor();
  assert.equal(await button("当前队列").getAttribute("aria-pressed"), "true");
  assert.equal(await page.locator(".pc-block").count(), 2);
  assert.equal(await page.locator(".pc-unavailable").count(), 2);
  await page.getByText("等待回执", { exact: false }).first().waitFor();
  await shot("queue-risk");
  await button("对比策略").click();
  const comparison = page.getByRole("dialog", { name: "对比策略" });
  await comparison.getByText(/能够保住交期/).waitFor();
  assert.equal(calls.filter(c => c.path === "simulate").length, 0);
  assert.deepEqual(Object.keys(calls.at(-1).body).sort(), ["extra", "horizon", "mode", "overrides", "revision"]);
  await comparison.getByText("查看影响").first().click();
  await comparison.getByText(/镀膜.*推迟/).first().waitFor();
  await shot("compare");
  await comparison.getByRole("button", { name: "预览保交期" }).click();
  await comparison.waitFor({ state: "hidden" });
  assert.equal(last().strategy, "deadline");
  await button("重置").click();
  hold = new Promise(resolve => { release = resolve; });
  await button("少等待").click();
  try {
    await page.getByText("正在处理…").waitFor();
    assert.equal(await page.getByLabel("优先级 1–10").isDisabled(), true);
    assert.equal(await page.getByLabel("截止时间（北京时间）").isDisabled(), true);
  } finally { hold = null; release(); }
  await button("重置").click();
  await button("试排保交期").click();
  await button("应用排程").waitFor();
  assert.equal(last().strategy, "deadline");
  assert.equal(await button("建议排程").getAttribute("aria-pressed"), "true");
  await page.getByLabel("优先级 1–10").fill("8");
  assert.equal(await button("应用排程").count(), 0);
  await page.locator(".pc-inspector select").selectOption("t0");
  await page.getByLabel("耗时（分钟）").fill("25");
  await page.locator(".pc-inspector select").selectOption("t1");
  assert.equal(await page.getByLabel("优先级 1–10").inputValue(), "8");
  await button("还原输入").click();
  assert.equal(await page.getByLabel("优先级 1–10").inputValue(), "3");
  const due = page.getByLabel("截止时间（北京时间）");
  assert.equal(await due.inputValue(), "2027-01-01T01:20");
  await due.fill("2027-01-01T03:00");
  await button("模拟调整").click();
  await button("周").click();
  await page.locator('button[aria-pressed=true]').filter({ hasText: /^周$/ }).waitFor();
  assert.equal(last().horizon, 10080);
  assert.deepEqual(last().overrides, [{ id: "t1", deadline_at: "2027-01-01T03:00:00+08:00" }]);
  await button("任务清单").click();
  await page.getByLabel("搜索任务").fill("run-1");
  await page.getByLabel("选择筛选结果").check();
  await page.getByLabel("批量优先级").fill("9");
  await button("批量试排").click();
  await button("甘特图").click();
  assert.deepEqual(last().overrides, [{ id: "t1", deadline_at: "2027-01-01T03:00:00+08:00", priority: 9 }]);
  await button("撤销").click();
  await page.waitForFunction(() => document.querySelector('.pc-inspector input[type="number"]')?.value === "3");
  assert.equal(last().overrides[0].priority, undefined);
  await button("应用排程").click();
  const confirmation = page.getByRole("dialog", { name: "确认应用实时排程" });
  await confirmation.getByText(/01\/01 01:20 → 01\/01 03:00/).waitFor();
  await confirmation.getByText(/北京时间 01\/01 00:00:00 前确认/).waitFor();
  await page.getByLabel("已核对实时队列和任务顺序").check();
  revision = "b";
  await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
  await button("保留调整并重新试排").click();
  await button("应用排程").click();
  assert.equal(last().revision, "b");
  assert.equal(await button("确认应用").isDisabled(), true);
  await button("关闭").click();
  await button("设备资源").click();
  await button("从流程登记").click();
  await button("填入配置").click();
  assert.equal(await page.getByLabel("设备标识").inputValue(), "eds");
  assert.equal(await page.getByLabel("网关标识").inputValue(), "east");
  assert.equal(await page.getByLabel("启用托管").isChecked(), false);
  await button("关闭").click();
  await button("智能排程").click();
  await page.setViewportSize({ width: 390, height: 844 });
  await shot("decision-mobile");
  await button("对比策略").click();
  await comparison.getByText(/能够保住交期/).waitFor();
  assert.ok(await comparison.locator("table").evaluate(el => el.scrollWidth <= el.parentElement.clientWidth + 1));
  await button("关闭").click();
  await page.goto(base + "?view=planning&focus_run=run-1");
  await page.locator(".pc-inspector").getByText(/后续排队预计增加 35 分钟/).waitFor();
  assert.equal(await page.locator(".pc-inspector select").inputValue(), "t1");
  assert.equal(await page.locator('link[rel="icon"]').count(), 1);
  await button("放大时间轴").click();
  assert.ok(await page.locator(".pc-chart .pc-scroll").evaluate(el => el.scrollWidth > 900));
  await button("缩小时间轴").click();
  await button("任务清单").click();
  assert.ok(await page.locator(".pc-list table").evaluate(el => el.scrollWidth <= el.parentElement.clientWidth + 1));
  empty = true;
  await page.goto(base + "?view=planning");
  await button("体验示例").waitFor();
  assert.equal(await button("实时队列").getAttribute("aria-pressed"), "true");
  assert.equal(await page.locator(".pc-metrics").count(), 0);
  await button("从流程登记").click();
  await button("填入配置").waitFor();
  assert.deepEqual(errors, []);
  console.log("Live queue, risk action, Beijing deadlines, horizon, bulk search, undo, revision and resource onboarding passed.");
} finally { await browser.close(); }
