"""Explain individual deadline risks without dispatching or changing a proposed order."""
from collections import Counter


def _earliest(jobs, order):
    """Optimistic lower bounds. Allow every task to take its best slot, ignoring competitors."""
    result = {}
    for key in order:
        job = jobs[key]
        if not job.slots or any(p not in result for p in job.depends_on):
            continue
        ready = max([job.ready, *(result[p] for p in job.depends_on)])
        result[key] = max(ready, min(s.available for s in job.slots)) + job.duration
    return result


def explain(report, jobs, order, tasks, resources, horizon):
    """Replay the selected slot order with longer durations. This is a scenario, not a probability."""
    raw = {task["id"]: task for task in tasks}
    devices = {device["id"]: device for device in resources}
    lower = _earliest(jobs, order)
    lane_end, stress, signals = {}, {}, []
    minutes, counts = Counter(), Counter()
    waits = []
    due = 0
    for entry in report["entries"]:
        key, device, slot = entry["id"], entry["resource_id"], entry["slot"]
        job = jobs[key]
        lane = (device, slot)
        high = devices[device].get("high_available", devices[device]["available"])[slot - 1]
        start = max([entry["start"], lane_end.get(lane, high), *(stress[p] for p in job.depends_on)])
        end = start + max(job.duration, raw[key].get("high_duration") or 0)
        stress[key] = lane_end[lane] = end
        slack = None if job.deadline is None else job.deadline - entry["end"]
        entry.update(earliest_end=lower[key], stress_end=end, slack=slack)
        minutes[device] += job.duration
        counts[device] += 1
        waits.append(job.wait + entry["start"] - job.ready)
        if slack is None:
            continue
        due += 1
        if slack < 0:
            possible = lower[key] <= job.deadline
            signals.append(dict(id=key, kind="late", minutes=-slack,
                                action="deadline" if possible else "review",
                                reason="调整顺序仍有机会赶上" if possible else "即使优先安排也赶不上截止时间"))
        elif end > job.deadline:
            signals.append(dict(id=key, kind="fragile", minutes=end - job.deadline, action="review",
                                reason="按历史较长耗时推演，可能超过截止时间"))

    for row in report["blocked"]:
        key = row["id"]
        job = jobs[key]
        due += int(job.deadline is not None and job.deadline <= horizon)
        row["earliest_end"] = lower.get(key)
        if not job.slots:
            action = "resource"
        elif any(p not in stress for p in job.depends_on):
            action = "dependency"
            row["blocked_by"] = next(p for p in job.depends_on if p not in stress)
        elif job.deadline is not None and lower[key] <= job.deadline <= horizon:
            action = "deadline"
        else:
            action = "window"
        signals.append(dict(id=key, kind="blocked", minutes=0, action=action, reason=row["reason"]))

    loads = []
    for key, total in minutes.items():
        usable = sum(max(0, horizon - t) for t in devices[key]["available"] if t is not None)
        if usable:
            loads.append(dict(resource_id=key, count=counts[key], minutes=total,
                              utilization=round(100 * total / usable, 1)))
    levels = {"late": 0, "blocked": 1, "fragile": 2}
    signals.sort(key=lambda row: (levels[row["kind"]], -row["minutes"], row["id"]))
    kinds = Counter(row["kind"] for row in signals)
    report["analysis"] = dict(signals=signals, due=due, late=kinds["late"], blocked=kinds["blocked"],
                              fragile=kinds["fragile"], mean_wait=round(sum(waits) / len(waits), 1) if waits else None,
                              bottleneck=max(loads, key=lambda r: (r["utilization"], r["minutes"]), default=None))
    return report


def impact(before, after):
    old = {entry["id"]: entry["start"] for entry in before["entries"]}
    new = {entry["id"]: entry["start"] for entry in after["entries"]}
    changes = [dict(id=key, before=start, after=new.get(key)) for key, start in old.items()
               if new.get(key) != start]
    for entry in before["blocked"]:
        if entry["id"] in new:
            changes.append(dict(id=entry["id"], before=None, after=new[entry["id"]]))
    late_before = {e["id"] for e in before["entries"] if (e.get("slack") or 0) < 0}
    late_after = {e["id"] for e in after["entries"] if (e.get("slack") or 0) < 0}
    return dict(changes=changes, newly_blocked=sum(row["after"] is None for row in changes),
                newly_late=len((late_after - late_before) & old.keys()),
                advanced=sum(row["before"] is None or row["after"] is not None and row["after"] < row["before"]
                             for row in changes),
                delayed=sum(row["before"] is not None and row["after"] is not None and row["after"] > row["before"]
                            for row in changes))


def _summary(plan, horizon):
    later = sum(row["slack"] is not None and row["end"] + row["slack"] > horizon for row in plan["entries"])
    timely = sum(row["slack"] is not None and row["slack"] >= 0 and row["end"] + row["slack"] <= horizon
                 for row in plan["entries"])
    return dict(completed=len(plan["entries"]), timely=timely, due=plan["analysis"]["due"] - later,
                mean_wait=plan["analysis"]["mean_wait"], fragile=plan["analysis"]["fragile"],
                blocked=len(plan["blocked"]), makespan=plan["metrics"]["makespan"])


def _quality(row):
    effects = row["impact"]
    return (row["timely"], row["completed"], -row["fragile"], -effects["newly_late"],
            -effects["newly_blocked"], -effects["delayed"], -(row["mean_wait"] or 0))


def _comparison_details(reference, row):
    """Describe differences only when both sides of the comparison are meaningful."""
    facts = []
    if row["due"] and (reference["timely"], reference["due"]) != (row["timely"], row["due"]):
        facts.append(f"按时完成 {row['timely']}/{row['due']} 项")
    if row["completed"] == reference["completed"] and row["completed"]:
        saved = reference["mean_wait"] - row["mean_wait"]
        if saved:
            direction = "缩短" if saved > 0 else "增加"
            facts.append(f"平均等待{direction} {abs(saved):.1f} 分钟")
    elif row["completed"] != reference["completed"]:
        facts.append(f"窗口内完成 {row['completed']} 项")
    for field, label in (("delayed", "推迟"), ("newly_blocked", "移出窗口"), ("newly_late", "新增超期")):
        if count := row["impact"][field]:
            facts.append(f"{label} {count} 项")
    return "，".join(facts) + "。" if facts else ""


def _recommend(reference, options):
    # Compare directly in the original units. Avoid an arbitrary exchange rate between missed
    # commitments, delayed incumbents and minutes saved.
    values = [_quality(option) for option in options]
    best = tuple(map(max, zip(*values)))
    if all(value == best for value in values):
        details = _comparison_details(reference, options[0])
        return dict(strategy=None, reason="三种策略的关键指标一致。" + (details or "可按任务顺序选择。"))
    if best in values:
        chosen = options[values.index(best)]
        return dict(strategy=chosen["strategy"], reason="各项比较指标均不逊于其他策略。" + _comparison_details(reference, chosen))
    by_strategy = {row["strategy"]: row for row in options}
    delivery, flow = by_strategy["deadline"], by_strategy["flow"]
    lost = delivery["timely"] - flow["timely"]
    if lost > 0 and delivery["completed"] == flow["completed"] and delivery["mean_wait"] > flow["mean_wait"]:
        saved = delivery["mean_wait"] - flow["mean_wait"]
        return dict(strategy=None, reason=f"与「保交期」相比，「少等待」平均少等 {saved:.1f} 分钟，但少 {lost} 项按时完成。")
    if lost > 0 and delivery["completed"] < flow["completed"]:
        fewer = flow["completed"] - delivery["completed"]
        return dict(strategy=None, reason=f"与「少等待」相比，「保交期」多 {lost} 项按时完成，但窗口内完成总数少 {fewer} 项。")
    gap = best[0] - min(value[0] for value in values)
    if gap:
        reason = f"各方案按交期完成的任务数相差 {gap} 项，请结合完成总数和对已有任务的影响选择。"
    else:
        reason = "各策略的等待时间、波动风险或对已有任务的影响各有取舍，请对比后选择。"
    return dict(strategy=None, reason=reason)


def compare_options(previous, plans, horizon):
    options = [dict(strategy=plan["strategy"], solver=plan["solver"], impact=impact(previous, plan),
                    **_summary(plan, horizon)) for plan in plans]
    reference = _summary(previous, horizon)
    return dict(reference=reference, options=options, due=options[0]["due"],
                recommendation=_recommend(reference, options))
