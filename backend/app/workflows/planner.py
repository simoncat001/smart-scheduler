"""Read-only, finite-horizon planning. All offsets and durations are whole minutes."""
from bisect import insort
from collections import Counter, defaultdict
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from math import ceil, isfinite
from statistics import median
from typing import NamedTuple

from app.workflows.planning_insights import explain
from app.workflows.planning_queue import project


def _integer(value, field, low=None, high=None):
    if type(value) is not int or (low is not None and value < low) or (high is not None and value > high):
        raise ValueError(f"{field} 必须是有效范围内的整数")
    return value


def predict_duration(samples: list[float], fallback: int) -> int:
    """Use the median of at least three valid observations from one historical group."""
    _integer(fallback, "默认耗时", 1)
    valid = [x for x in samples if type(x) in (int, float) and isfinite(x) and x > 0]
    return ceil(median(valid)) if len(valid) >= 3 else fallback


class _Slot(NamedTuple):
    resource_id: str
    number: int
    available: int


@dataclass(frozen=True, slots=True)
class _Task:
    id: str
    slots: tuple[_Slot, ...]
    duration: int
    priority: int
    ready: int
    wait: int
    deadline: int | None
    depends_on: tuple[str, ...]

    @property
    def weight(self):
        # Age by one priority point every 30 minutes. Protect a deadline with <=30 minutes of slack.
        urgent = self.deadline is not None and self.deadline - self.ready - self.duration <= 30
        return self.priority + min(24, self.wait // 30) + (10 if urgent else 0)


def _index(rows, kind):
    if not isinstance(rows, list):
        raise ValueError(f"{kind}必须是列表")
    result = {}
    for row in rows:
        key = row.get("id") if isinstance(row, dict) else None
        if not isinstance(key, str) or not key.strip() or key in result:
            raise ValueError(f"{kind} ID 必须非空且唯一")
        result[key] = row
    return result


def _ids(values, field):
    if not isinstance(values, list) or any(not isinstance(i, str) or not i.strip() for i in values):
        raise ValueError(f"{field} 必须是 ID 列表")
    return tuple(dict.fromkeys(values))


def _prepare(tasks, resources):
    slots = {}
    for key, row in _index(resources, "设备").items():
        capacity = _integer(row.get("capacity"), "设备容量", 1, 16)
        available = row.get("available")
        if not isinstance(available, list) or len(available) != capacity:
            raise ValueError("每个设备槽都需要一个可用时间")
        status = row.get("status")
        if status not in ("available", "busy", "maintenance", "offline", "uncertain"):
            raise ValueError("设备状态无效")
        # A slot whose release time is unknown contributes no forecast capacity.
        lanes = tuple(_Slot(key, i, _integer(t, "可用时间", 0))
                      for i, t in enumerate(available, 1) if t is not None)
        slots[key] = lanes if status in ("available", "busy") else ()

    by_id = _index(tasks, "任务")
    if len(by_id) > 120:
        raise ValueError("每轮最多排程 120 个任务")
    jobs = {}
    for key, row in by_id.items():
        parents = _ids(row.get("depends_on", []), "前置任务")
        if any(parent not in by_id for parent in parents):
            raise ValueError(f"任务 {key} 引用了不存在的前置任务")
        candidates = _ids(row.get("resource_ids", []), "候选设备")
        due = row.get("deadline")
        jobs[key] = _Task(
            key, tuple(slot for rid in candidates for slot in slots.get(rid, ())),
            _integer(row.get("duration"), "预计耗时", 1),
            _integer(row.get("priority", 5), "优先级", 1, 10),
            _integer(row.get("ready", 0), "就绪时间", 0),
            _integer(row.get("wait", 0), "已等待时间", 0),
            None if due is None else _integer(due, "截止时间"), parents,
        )
    try:
        order = list(TopologicalSorter({k: job.depends_on for k, job in jobs.items()}).static_order())
    except CycleError as error:
        raise ValueError("前置任务存在循环依赖") from error
    return jobs, order, slots


def _first_gap(calendar, ready, duration):
    for start, end in calendar:
        if ready + duration <= start:
            break
        ready = max(ready, end)
    return ready


def _latest_starts(jobs, order, horizon):
    """Pass a due date backwards through all required preparation steps."""
    latest = {}
    for key in reversed(order):
        job = jobs[key]
        if job.deadline is not None and job.ready + job.duration <= job.deadline <= horizon:
            latest[key] = min(latest.get(key, horizon), job.deadline - job.duration)
        if key in latest:
            for parent in job.depends_on:
                latest[parent] = min(latest.get(parent, horizon), latest[key] - jobs[parent].duration)
    return latest


def _greedy(jobs, horizon, order, rule):
    """Reserve the first fitting gap, including gaps ahead of future reservations."""
    calendars = defaultdict(list)
    fcfs = rule == "fcfs"
    latest = _latest_starts(jobs, order, horizon) if rule == "deadline" else {}

    def rank(job):
        if fcfs:
            return -job.wait, job.ready
        due = job.deadline if job.deadline is not None else horizon + 1
        normal = (-job.weight, due, len(job.slots), job.duration)
        if rule == "deadline":
            return latest.get(job.id, horizon + 1), *normal
        if rule == "flow":
            return job.duration, *normal
        return normal

    # Keep equally early slots free for other tasks with fewer alternatives.
    demand = Counter(s for job in jobs.values() for s in job.slots) if not fcfs else Counter()
    pending = jobs.copy()
    plan = {}
    while pending:
        available = [job for job in pending.values() if all(p not in pending for p in job.depends_on)]
        job = min(available, key=rank)
        del pending[job.id]
        if not fcfs:
            demand.subtract(job.slots)
        if not job.slots or any(p not in plan for p in job.depends_on):
            continue
        ready = max([job.ready] + [plan[p][0] + jobs[p].duration for p in job.depends_on])
        start, _, slot = min(
            (_first_gap(calendars[s], max(ready, s.available), job.duration), demand[s], s) for s in job.slots
        )
        if start + job.duration <= horizon:
            insort(calendars[slot], (start, start + job.duration))
            plan[job.id] = (start, slot)
    return plan


def _rewards(jobs, horizon, strategy):
    # Each level outweighs every possible gain at the lower levels. With 120 jobs,
    # 10080 minutes and weight <= 44 even the largest total fits in a signed int64.
    unit = horizon * sum(job.weight for job in jobs.values()) + 1
    volume = unit * (len(jobs) + 1)
    if strategy == "deadline":
        return unit, volume, 0
    if strategy == "flow":
        return unit * (horizon * len(jobs) + 1), 0, unit
    if strategy != "balanced":
        raise ValueError("排程策略无效")
    return volume, unit, 0


def _score(plan, jobs, horizon, rewards):
    """Compare heuristic candidates and time-limited solutions with identical weights."""
    completed, due, fast = rewards
    score = completed * len(plan)
    for key, (start, _) in plan.items():
        job = jobs[key]
        if job.deadline is not None and start + job.duration <= job.deadline <= horizon:
            score += due
        score += (job.weight + fast) * (horizon - (start - job.ready))
    return score


def _solve(jobs, order, horizon, hint, weights):
    if not jobs or sum(len(j.slots) for j in jobs.values()) > 4000:
        return None
    try:
        from ortools.sat.python import cp_model
    except (ImportError, OSError):
        return None

    model = cp_model.CpModel()
    intervals = defaultdict(list)
    choices, starts, active = {}, {}, {}
    completed, due, fast = weights
    rewards = []
    for key in order:
        job = jobs[key]
        slots = [s for s in job.slots if max(s.available, job.ready) + job.duration <= horizon]
        if not slots or any(p not in active for p in job.depends_on):
            continue
        selected = active[key] = model.new_bool_var(f"selected_{key}")
        start = starts[key] = model.new_int_var(0, horizon - job.duration, f"start_{key}")
        model.add(start == 0).only_enforce_if(~selected)
        for p in job.depends_on:
            model.add_implication(selected, active[p])
            model.add(start >= starts[p] + jobs[p].duration).only_enforce_if(selected)

        hint_start, hint_slot = hint.get(key, (0, None))
        model.add_hint(start, hint_start)
        model.add_hint(selected, int(key in hint))
        alternatives = {}
        for slot in slots:
            use = alternatives[slot] = model.new_bool_var("")
            model.add(start >= max(slot.available, job.ready)).only_enforce_if(use)
            intervals[slot].append(model.new_optional_fixed_size_interval_var(start, job.duration, use, ""))
            model.add_hint(use, int(slot == hint_slot))
        choices[key] = alternatives
        model.add(sum(alternatives.values()) == selected)
        rewards.append(completed * selected)
        rewards.append((job.weight + fast) * ((horizon + job.ready) * selected - start))
        if due and job.deadline is not None and job.duration <= job.deadline <= horizon:
            timely = model.new_bool_var("")
            model.add_implication(timely, selected)
            model.add(start + job.duration <= job.deadline).only_enforce_if(timely)
            rewards.append(due * timely)

    if not active:
        return None
    for lane in intervals.values():
        model.add_no_overlap(lane)
    model.maximize(sum(rewards))
    solver = cp_model.CpSolver()
    solver.parameters.num_search_workers = 1
    solver.parameters.random_seed = 0
    solver.parameters.max_time_in_seconds = 0.4
    if solver.solve(model) not in (cp_model.OPTIMAL, cp_model.FEASIBLE):
        return None
    return {key: (solver.value(starts[key]), slot) for key, options in choices.items()
            for slot, use in options.items() if solver.boolean_value(use)}


def _report(plan, jobs, horizon, capacity_minutes, *, fcfs=False):
    entries, blocked, waits = [], [], []
    timely = due = 0
    for key, job in jobs.items():
        if job.deadline is not None and (job.deadline <= horizon or key in plan):
            due += 1
        if key not in plan:
            if any(p not in plan for p in job.depends_on):
                reason = "前置任务未排入当前窗口"
            elif not job.slots:
                reason = "没有可用候选设备，请检查设备配置及状态"
            else:
                reason = f"窗口内没有满足约束的连续 {job.duration} 分钟空档"
            blocked.append(dict(id=key, reason=reason))
            continue
        start, slot = plan[key]
        end = start + job.duration
        waits.append(job.wait + start - job.ready)
        parts = ["先到先服务" if fcfs else f"优先级 {job.priority}，已等 {job.wait} 分钟，权重 {job.weight}"]
        if job.depends_on:
            parts.append("前置任务完成后开始")
        if slot.available:
            parts.append(f"设备槽从第 {slot.available} 分钟可用")
        if job.deadline is not None:
            timely += end <= job.deadline
            parts.append("预计准时" if end <= job.deadline else f"预计逾期 {end - job.deadline} 分钟")
        entries.append(dict(id=key, resource_id=slot.resource_id, slot=slot.number, start=start, end=end,
                            reason="，".join(parts)))
    entries.sort(key=lambda row: (row["start"], row["resource_id"], row["slot"]))
    busy = sum(jobs[key].duration for key in plan)
    metrics = dict(
        wait_p95=sorted(waits)[ceil(0.95 * len(waits)) - 1] if waits else None,
        utilization=round(100 * busy / capacity_minutes, 2) if capacity_minutes else 0,
        on_time=round(100 * timely / due, 2) if due else None,
        throughput=len(entries),
        makespan=max((e["end"] for e in entries), default=None),
    )
    return dict(entries=entries, blocked=blocked, metrics=metrics)


def current_plan(tasks, resources, now, horizon):
    """Report the existing managed queue as it would run, without any reordering."""
    jobs, order, slots = _prepare(tasks, resources)
    schedule = project(tasks, resources, now)
    by_slot = {(s.resource_id, s.number): s for group in slots.values() for s in group}
    chosen = {key: (row["start"], by_slot[row["resource_id"], row["slot"]])
              for key, row in schedule.items() if row["end"] <= horizon}
    capacity = sum(max(0, horizon - s.available) for lanes in slots.values() for s in lanes)
    report = _report(chosen, jobs, horizon, capacity)
    positions = {task["id"]: task.get("position") for task in tasks}
    for entry in report["entries"]:
        entry["reason"] = "按已确认的队列顺序执行" if positions[entry["id"]] else "按当前优先级和等待时间排队"
    return explain(report, jobs, order, tasks, resources, horizon)


def build_plans(tasks: list[dict], resources: list[dict], *, horizon: int = 1440,
                strategies=("balanced", "deadline", "flow")) -> list[dict]:
    """Share constraints and candidate calendars. Each objective still gets its own score and solve."""
    _integer(horizon, "排程窗口", 1, 10080)
    jobs, order, slots = _prepare(tasks, resources)
    capacity = sum(max(0, horizon - s.available) for lanes in slots.values() for s in lanes)
    baseline = _greedy(jobs, horizon, order, "fcfs")
    candidates = [_greedy(jobs, horizon, order, rule) for rule in ("balanced", "deadline", "flow")]
    candidates.append(baseline)
    reports = []
    for strategy in strategies:
        weights = _rewards(jobs, horizon, strategy)
        greedy = max(candidates, key=lambda plan: _score(plan, jobs, horizon, weights))
        solution = _solve(jobs, order, horizon, greedy, weights)
        use_solver = (solution is not None and
                      _score(solution, jobs, horizon, weights) >= _score(greedy, jobs, horizon, weights))
        chosen = solution if use_solver else greedy
        report = {
            "solver": "cp-sat" if use_solver else "greedy",
            "strategy": strategy,
            **_report(chosen, jobs, horizon, capacity, fcfs=chosen is baseline),
            "baseline": _report(baseline, jobs, horizon, capacity, fcfs=True),
        }
        reports.append(explain(report, jobs, order, tasks, resources, horizon))
    return reports


def build_plan(tasks: list[dict], resources: list[dict], *, horizon: int = 1440,
               strategy: str = "balanced") -> dict:
    """Plan without dispatching or changing the inputs. A missing solver falls back to list scheduling."""
    return build_plans(tasks, resources, horizon=horizon, strategies=(strategy,))[0]
