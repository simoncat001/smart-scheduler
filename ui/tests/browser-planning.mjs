import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { saveScreenshot } from "./fixtures/browser-output.js";

const { chromium } = createRequire(import.meta.url)("playwright");
const base = process.env.WORKFLOW_PREVIEW_URL || "http://127.0.0.1:5175/";
const browser = await chromium.launch({ headless: true, channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 940 }, timezoneId: "Asia/Shanghai" });
page.setDefaultTimeout(6000);
const errors = [], calls = [];
page.on("pageerror", error => errors.push(error.message));

function board(mode, input = null) {
  const resource = {
    id: "xrd-1", name: "XRD 01", status: "available", configured_status: "available", capacity: 1,
    available: [0], gateway_id: "demo-1", adapter_id: "simulator", instrument_code: "xrd", managed: true, active: [],
  };
  const task = {
    id: "a", name: "A 组 XRD", resource_ids: [resource.id], duration: 120, priority: 4,
    wait: 10, ready: 0, deadline: 300, depends_on: [], samples: 10,
  };
  const entries = [
    { id: "a", start: 0, end: 120, resource_id: "xrd-1", slot: 1, reason: "预计准时" },
    { id: "b", start: 120, end: 300, resource_id: "xrd-1", slot: 1, reason: "预计准时" },
  ];
  const metrics = { throughput: 2, makespan: 300, wait_p95: 120, on_time: 100, utilization: 20.83 };
  const extra = input?.extra || [];
  const tasks = [{ ...task, ...input?.overrides[0] }, { ...task, id: "b", name: "B 组 XRD", duration: 180 }, ...extra];
  return {
    mode, revision: "test-revision", anchor: "2026-12-18T08:00:00+08:00", resources: [resource,
      { ...resource, id: "eds", name: "EDS", status: "uncertain", active: [
        { id: "hold", status: "terminated", name: "未核实任务" }, { id: "running", status: "running", name: "执行中" },
      ] }],
    tasks, alerts: [{ category: "设备占用", name: "EDS 需要核实", action: "请现场核实" }],
    run_estimates: mode === "live" ? [{ name: "制备流程", run_id: "example-run", end: 200, reason: "含下游解析" }] : [],
    plan: {
      solver: "greedy", metrics, entries, blocked: extra.map(item => ({ id: item.id, reason: "窗口不足" })),
      baseline: { entries, metrics, blocked: [] },
    },
    ...(input && {
      token: mode === "live" && !extra.length ? "preview-only" : null,
      intent: { source: "rules", summary: "已调整", overrides: input.prompt ? [{ id: "a", priority: 10 }] : [] },
      impact: { delayed: 1, advanced: 0, newly_blocked: 0, changes: [{ id: "b", before: 120, after: 165 }] },
    }),
  };
}

const draft = { id: "flow", name: "实验草稿", revision: 7,
  graph: { nodes: [{ id: "n", label: "制备", runtime_params: { temperature: 375, pressure: "manual" } }], edges: [] } };
await page.route("**/api/**", async route => {
  const req = route.request();
  const url = new URL(req.url());
  const path = url.pathname.replace("/api/v1", "");
  const body = req.postDataJSON();
  const method = req.method();
  calls.push({ path, method, body });
  const reply = json => route.fulfill({ json });
  if (path === "/planning/board") return reply(board(url.searchParams.get("mode")));
  if (path === "/planning/simulate") return reply(board(body.mode, body));
  if (path === "/planning/resources/xrd-3" && !body.prior_stopped) {
    return route.fulfill({ status: 409, json: { detail: "请核实历史指令，存在未确认占用" } });
  }
  if (["/planning/resources/xrd-3", "/planning/apply", "/planning/release/hold"].includes(path)) return reply({});
  if (path === "/planning/observations") return reply({ observations: [{ parameters: { temperature: 370, pressure: .8 }, value: 16 }] });
  if (path === "/planning/experiment") return reply({
    method: "空间覆盖采样", decision: "建议补充实验", reason: "样本少",
    recommendations: [{ parameters: { temperature: 395, pressure: .66 }, estimate: null, reason: "建议复测" }],
  });
  if (path === "/workflows") return reply([draft]);
  if (path === "/workflows/flow") return reply(draft);
  errors.push(method + " " + path);
  return route.fulfill({ status: 400, json: { detail: "Unexpected request" } });
});

const button = name => page.getByRole("button", { name, exact: true });
const visible = value => page.getByText(value, { exact: false }).first().waitFor();
const shot = async name => {
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), name);
  await saveScreenshot(page, name + ".png");
};

try {
  await page.goto(new URL("/?view=planning", base).href);
  await visible("设备甘特图");
  assert.equal(calls.length, 1);
  await shot("planning-live");
  await page.getByText(/流程预计完成时间/).click();
  await visible("含下游解析");
  await page.getByLabel("优先级 1–10").fill("9");
  await page.getByLabel("截止时间（北京时间）").fill("");
  await button("模拟调整").click();
  await visible("推迟 45 分钟");
  assert.deepEqual(calls.at(-1).body.overrides, [{ id: "a", priority: 9, deadline: null }]);
  await button("应用排程").click();
  assert.ok(await button("确认应用").isDisabled());
  assert.ok(calls.every(call => call.path !== "/planning/apply"));
  await page.getByLabel("已核对实时队列和任务顺序").check();
  await button("确认应用").click();
  await visible("排程已保存");
  assert.deepEqual(calls.find(call => call.path === "/planning/apply").body, { token: "preview-only", confirmed: true });

  await button("模拟插队").click();
  await page.getByLabel("临时任务名").fill("急件");
  await page.getByLabel("XRD 01", { exact: true }).check();
  await button("预览插队影响").click();
  await visible("项模拟插单");
  assert.ok(await button("应用排程").isDisabled());
  assert.equal(calls.at(-1).body.extra[0].name, "急件");
  await button("重置").click();
  await page.getByLabel("排程助手").fill("优先安排 A 组 XRD");
  await button("预览建议").click();
  await visible("规则建议");
  assert.equal(calls.at(-1).body.use_model, false);

  await button("设备资源").click();
  assert.equal(await button("核实并释放").count(), 1);
  await button("核实并释放").click();
  await page.getByLabel("核实记录").fill("已核实停机");
  assert.ok(await button("确认释放占用").isDisabled());
  await page.getByLabel("已在设备端核实").check();
  await button("确认释放占用").click();
  await visible("已释放核实过的设备占用");
  await button("新增设备").click();
  await page.getByLabel("设备标识").fill("xrd-3");
  await page.getByLabel("设备名称").fill("XRD 03");
  await page.getByLabel("网关标识").fill("xrd-03");
  await page.getByLabel("适配器标识").fill("simulator");
  await page.getByLabel("启用托管").check();
  await page.getByLabel("已核对设备身份").check();
  await button("保存设备配置").click();
  await visible("请核实历史指令");
  assert.ok(await button("保存设备配置").isDisabled());
  await page.getByLabel("已在现场确认历史指令").check();
  await button("保存设备配置").click();
  await visible("设备配置已保存");
  assert.deepEqual(calls.filter(call => call.path === "/planning/resources/xrd-3").map(call => call.body.prior_stopped), [false, true]);
  await page.getByRole("button", { name: /异常诊断/ }).click();
  await visible("请现场核实");

  await button("实验决策").click();
  await button("导入历史观测").click();
  await visible("已导入 1 条");
  await button("判断结果并推荐下一轮").click();
  await visible("建议补充实验");
  await button("核对并写入草稿").click();
  await page.getByLabel("目标草稿").selectOption("flow");
  await page.getByLabel("目标节点").selectOption("n");
  await visible("跳过 pressure");
  assert.ok(await button("确认写入草稿").isDisabled());
  await page.getByLabel("已核对参数和单位").check();
  await button("确认写入草稿").click();
  await visible("已更新草稿");
  const saved = calls.find(call => call.method === "PUT" && call.path === "/workflows/flow");
  assert.equal(saved.body.revision, 7);
  assert.deepEqual(saved.body.graph.nodes[0].runtime_params, { temperature: 395, pressure: "manual" });
  await button("智能排程").click();
  await button("历史回放").click();
  await button("播放排程").click();
  await button("暂停回放").click();
  await button("示例数据").click();
  await button("周").click();
  await visible("设备甘特图");
  assert.equal(await button("应用排程").count(), 0);
  await button("切换深色主题").click();
  await shot("planning-week-dark");
  await page.setViewportSize({ width: 390, height: 844 });
  await shot("planning-mobile");
  await button("实验决策").click();
  await shot("planning-experiment-mobile");
  assert.deepEqual(errors, []);
  console.log("PASS planning preview, apply, insertion, assistant, resource guards, experiment draft, replay, day/week, mobile. APIs mocked.");
} catch (error) {
  console.error({ errors, page: (await page.locator("body").innerText()).slice(-800) });
  throw error;
} finally { await browser.close(); }
