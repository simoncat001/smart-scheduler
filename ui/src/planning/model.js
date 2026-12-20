export const DAY = 1440;
export const WEEK = DAY * 7;
export const statusNames = {
  available: "可用", offline: "离线", maintenance: "维护", busy: "使用中", uncertain: "待核实",
};

export function taskLabel(task) {
  return task.run_id ? task.name + " · " + task.run_id.slice(0, 8) : task.name;
}

const timeZone = "Asia/Shanghai";
const dateTime = new Intl.DateTimeFormat("zh-CN", {
  timeZone,
  month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const hour = new Intl.DateTimeFormat("zh-CN", { timeZone, hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
const seconds = new Intl.DateTimeFormat("zh-CN", {
  timeZone, month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const date = new Intl.DateTimeFormat("zh-CN", { timeZone, month: "numeric", day: "numeric" });

export function when(anchor, minutes = 0, style = "full") {
  const instant = new Date(Date.parse(anchor) + minutes * 60_000);
  const format = style === "time" ? hour : style === "date" ? date : style === "seconds" ? seconds : dateTime;
  return Number.isFinite(instant.getTime()) ? format.format(instant) : "—";
}

// A datetime-local control holds a wall time. Keep that wall clock in Beijing even for remote users.
export function beijingInput(anchor, minutes = 0) {
  const instant = new Date(Date.parse(anchor) + (minutes + 480) * 60_000);
  return Number.isFinite(instant.getTime()) ? instant.toISOString().slice(0, 16) : "";
}

export function deadlineInput(task, anchor) {
  if (task.deadline_at) return beijingInput(task.deadline_at);
  return task.deadline == null ? "" : beijingInput(anchor, task.deadline);
}

export function deadlineLabel(task, anchor) {
  if (task.deadline_at) return when(task.deadline_at);
  return task.deadline == null ? "—" : when(anchor, task.deadline);
}

export function confirmationDetails(task, previous, anchor) {
  const prior = previous || task;
  const due = item => item.deadline == null && !item.deadline_at ? "无截止要求" : deadlineLabel(item, anchor);
  const pair = (before, after) => before === after ? after : before + " → " + after;
  const dates = pair(due(prior), due(task));
  return [
    "优先级 " + pair(prior.priority, task.priority),
    "耗时 " + pair(duration(prior.duration), duration(task.duration)),
    dates === "无截止要求" ? dates : "截止 " + dates,
  ].join(" · ");
}

export function deadlineChange(value) {
  return value ? { deadline_at: value + ":00+08:00" } : { deadline: null };
}

export function duration(minutes) {
  if (!Number.isFinite(minutes)) return "—";
  minutes = Math.round(minutes);
  const hours = Math.floor(minutes / 60);
  const rest = Math.round(minutes % 60);
  return hours ? hours + " 小时" + (rest ? " " + rest + " 分" : "") : rest + " 分钟";
}

export function planStats(plan) {
  const specs = [
    ["wait_p95", "等待时间 P95", "分钟", -1, "95% 已排任务的等待时间不超过该值，含已等待的时间。"],
    ["on_time", "准时率", "%", 1, "在截止时间前完成的任务占比。"],
    ["utilization", "设备利用率", "%", 1, "排入任务占用的时间与窗口内设备可用时间的比值。"],
    ["throughput", "完成任务", "项", 1, "排程窗口内预计完成的任务数。"],
    ["makespan", "全部完成用时", "分钟", -1, "从窗口开始到最后一项排入的任务结束。"],
  ];
  return specs.map(([key, label, unit, better, hint]) => {
    const value = plan.metrics[key];
    const base = plan.baseline.metrics[key];
    const delta = Number.isFinite(value) && Number.isFinite(base) ? +(value - base).toFixed(1) : null;
    return {
      key, label, unit: Number.isFinite(value) ? unit : "", hint, value: Number.isFinite(value) ? +value.toFixed(1) : "—",
      base: Number.isFinite(base) ? +base.toFixed(1) + (unit === "%" ? "%" : "") : "—",
      tone: !delta ? "" : delta * better > 0 ? "good" : "bad",
      delta: delta === null ? "—" : delta === 0 ? "持平" : (delta > 0 ? "+" : "") + delta + (unit === "%" ? " 个百分点" : ""),
    };
  });
}

export function simulationRequest(board, horizon, { overrides = [], extra = [], prompt = "", model = false, strategy = "balanced" } = {}) {
  return {
    mode: board.mode, revision: board.revision, horizon, strategy, overrides, extra, prompt: prompt.trim(),
    use_model: Boolean(prompt.trim() && model),
  };
}

export function canApply(board, extra) {
  return board?.mode === "live" && Boolean(board.token) && !board.truncated && !extra.length && board.plan.entries.length > 0;
}

export function mergeOverrides(current, next) {
  const merged = new Map(current.map(item => [item.id, item]));
  for (const change of next) {
    const item = { ...merged.get(change.id), ...change };
    if ("deadline_at" in change) delete item.deadline;
    if ("deadline" in change) delete item.deadline_at;
    merged.set(change.id, item);
  }
  return [...merged.values()];
}

export function fixedDeadlines(overrides, result) {
  const tasks = new Map(result.tasks.map(item => [item.id, item]));
  return mergeOverrides(overrides, result.intent?.overrides || []).map(item => {
    if (item.deadline == null || !tasks.get(item.id)?.deadline_at) return item;
    const { deadline, ...rest } = item;
    return { ...rest, deadline_at: tasks.get(item.id).deadline_at };
  });
}

export function planningDevices(board) {
  return board.mode === "live" ? board.resources.filter(item => item.managed !== false) : board.resources;
}

export function displayBoard(board, current) {
  if (!board) return null;
  const resources = planningDevices(board);
  if (!board.current) return { ...board, resources, baseLabel: "先到先排" };
  if (current) {
    return { ...board, resources, tasks: board.current.tasks, run_estimates: board.current.run_estimates,
      plan: { ...board.current, baseline: board.current }, impact: null, baseLabel: "" };
  }
  return { ...board, resources, plan: { ...board.plan, baseline: board.current }, baseLabel: "当前队列" };
}

export function survivingEdits(board, input) {
  const devices = new Set(planningDevices(board).map(row => row.id));
  const extra = input.extra.filter(task => task.resource_ids.every(key => devices.has(key)))
    .slice(0, Math.max(0, 120 - board.tasks.length));
  const ids = new Set([...board.tasks, ...extra].map(task => task.id));
  const overrides = input.overrides.filter(task => ids.has(task.id));
  const dropped = new Set([...input.extra, ...input.overrides].map(t => t.id).filter(key => !ids.has(key)));
  return { ...input, overrides, extra, dropped: dropped.size };
}

// Keep slot numbers one-based to match the planner, including simultaneous work.
export function makeLanes(board) {
  const tasks = new Map(board.tasks.map(task => [task.id, task]));
  const lanes = new Map(board.resources.map(resource => [resource.id,
    Array.from({ length: resource.capacity }, (_, i) => ({
      resource, slot: i + 1, available: resource.available[i], entries: [], baseline: [],
    })),
  ]));
  for (const [key, entries] of [["entries", board.plan.entries], ["baseline", board.plan.baseline.entries]]) {
    for (const entry of entries) {
      const lane = lanes.get(entry.resource_id)?.[entry.slot - 1];
      const task = tasks.get(entry.id);
      if (lane && task) lane[key].push({ ...entry, task });
    }
  }
  return [...lanes.values()].flat();
}

export function timelineWindow(board, horizon, focus, compare) {
  if (horizon === WEEK || !focus) return horizon;
  const last = Math.max(board.plan.metrics.makespan ?? 0, compare ? board.plan.baseline.metrics.makespan ?? 0 : 0);
  if (!Number.isFinite(last) || last <= 0) return horizon;
  return Math.min(horizon, Math.max(180, Math.ceil(last / 60) * 60));
}
