"""Forecast the real non-preemptive queue, including work that extends beyond the view."""
from collections import defaultdict
from datetime import datetime, timedelta
from heapq import heappop, heappush


def dispatch_key(position, priority, ready_at, deadline_at, duration, identity, now):
    """Shared by the worker and the read-only forecast. Confirmed positions precede new work."""
    age = max(0, (now - ready_at).total_seconds())
    urgent = deadline_at and (deadline_at - now).total_seconds() <= 60 * (30 + (duration or 0))
    weight = priority + min(24, age // 1800) + (10 if urgent else 0)
    return (position is None, position or 0, -weight, deadline_at or datetime.max, ready_at, identity)


def project(tasks, resources, now):
    """Assign the next feasible start in time order. Jobs without a route model independent work."""
    free = {d["id"]: list(d["available"]) for d in resources if d["status"] in {"available", "busy"}}
    first = {lane: min(t for t in slots if t is not None)
             for lane, slots in free.items() if any(t is not None for t in slots)}
    first[None] = 0  # Independent compute or internal node.
    jobs = {task["id"]: task for task in tasks}
    parents_left, children = {}, defaultdict(list)
    waiting, schedule = {}, {}

    def enqueue(key):
        task = jobs[key]
        lane = task["resource_ids"][0] if task["resource_ids"] else None
        if task.get("blocked") or lane not in first:
            return
        ready = max([task.get("ready", 0), *(schedule[p]["end"] for p in task.get("depends_on", []))])
        waiting[key] = (lane, ready, task.get("queued_at") or now + timedelta(minutes=ready))

    for key, task in jobs.items():
        parents = task.get("depends_on", [])
        parents_left[key] = len(parents)
        for parent in parents:
            children[parent].append(key)
        if not parents:
            enqueue(key)

    def consider(key):
        lane, ready, queued = waiting[key]
        if ready <= start and first[lane] <= start:
            task = jobs[key]
            rank = dispatch_key(task.get("position"), task["priority"], queued, task.get("due_at"),
                                task.get("manual_duration"), key, instant)
            heappush(ranked, (rank, key))

    while waiting:
        # Recalculate urgency and age once per event, including zero-length joins at that time.
        start = min(max(ready, first[lane]) for lane, ready, _ in waiting.values())
        instant = now + timedelta(minutes=start)
        ranked = []
        for key in waiting:
            consider(key)
        while ranked:
            _, key = heappop(ranked)
            lane, ready, _ = waiting[key]
            if first[lane] > start:
                continue
            del waiting[key]
            end = start + jobs[key]["duration"]
            slot = 0
            if lane is not None:
                slots = free[lane]
                slot = next(i for i, t in enumerate(slots) if t is not None and t <= start)
                slots[slot] = end
                first[lane] = min(t for t in slots if t is not None)
            schedule[key] = dict(id=key, start=start, end=end, ready=ready, resource_id=lane, slot=slot + 1)
            for child in children[key]:
                parents_left[child] -= 1
                if not parents_left[child]:
                    enqueue(child)
                    if child in waiting:
                        consider(child)
    return schedule


def estimate_runs(timelines, report, devices, tasks):
    """Keep planned jobs fixed and project later device demand by dependency-ready time.

    Only forecasts change. No future nodes are added to the ready queue or reserved on a device.
    """
    if not timelines:
        return []
    ends = {}
    free = {d["id"]: list(d["available"]) for d in devices if d["status"] in {"available", "busy"}}
    names = {d["id"]: d["name"] for d in devices}
    for entry in report["entries"]:
        ends[entry["id"]] = entry["end"]
        slots, slot = free[entry["resource_id"]], entry["slot"] - 1
        slots[slot] = max(slots[slot], entry["end"])
    # A real ready task outside the horizon still owns a place ahead of unready work.
    backlog = {task["resource_ids"][0] for task in tasks if task.get("run_id") and task["id"] not in ends}
    reasons = {}
    pending, children = {}, defaultdict(list)
    ready, done, independent = [], {}, {}
    waiting = defaultdict(set)
    for run_id, row in timelines.items():
        reason = row["reason"]
        if not reason and not all(key in ends for key in row["pending"].values()):
            reason = "仍有设备任务未排入当前窗口"
        if not reason and any(device in backlog for device in row["future"].values()):
            reason = "后续设备仍有任务未排入当前窗口"
        if reason:
            reasons[run_id] = reason
            continue
        for key, parents in row["parents"].items():
            pending[run_id, key] = len(parents)
            for parent in parents:
                children[run_id, parent].append(key)
            if not parents:
                heappush(ready, (0, run_id, key))

    while ready:
        start, run_id, key = heappop(ready)
        row = timelines[run_id]
        if key in row["pending"]:
            end = independent[run_id, key] = ends[row["pending"][key]]
        else:
            duration = row["durations"][key]
            device = row["future"].get(key)
            independent[run_id, key] = duration + max(
                (independent[run_id, p] for p in row["parents"][key]), default=0)
            end = start + duration
            if device:
                slots = free[device]
                first, index = min((minute, i) for i, minute in enumerate(slots) if minute is not None)
                if first > start:
                    waiting[run_id].add(names[device])
                    end = first + duration
                slots[index] = end
        done[run_id, key] = end
        for child in children[run_id, key]:
            pending[run_id, child] -= 1
            if not pending[run_id, child]:
                earliest = max(done[run_id, p] for p in row["parents"][child])
                heappush(ready, (earliest, run_id, child))

    estimates = []
    for run_id, row in timelines.items():
        reason = reasons.get(run_id)
        end = delay = None
        if not reason:
            end = max((done[run_id, key] for key in row["parents"]), default=0)
            delay = end - max((independent[run_id, key] for key in row["parents"]), default=0)
            reason = "按剩余流程和已知设备占用估算，未计入新到任务"
            if delay:
                reason = "后续排队预计增加 " + str(delay) + " 分钟，涉及 " + "、".join(sorted(waiting[run_id]))
        estimates.append(dict(run_id=run_id, name=row["name"], end=end, reason=reason, resource_delay=delay))
    return estimates
