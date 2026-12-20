"""Read-only views. Estimates never release a physical slot or advance a workflow."""
from collections import defaultdict
from datetime import UTC
import hashlib
import json
from math import ceil, floor

from sqlalchemy import and_, func, select
from sqlalchemy.orm import load_only

from app.workflows.list_deletion import visible_entry
from app.workflows.models import NodeAttempt, NodeRun, WorkflowDefinition, WorkflowRun, WorkflowVersion
from app.workflows.planner import predict_duration
from app.workflows.planning_advisor import diagnose
from app.workflows.planning_history import demo_data, replay_data
from app.workflows.planning_queue import estimate_runs
from app.workflows.planning_resources import active_status, snapshot


def timing_samples(session, versions):
    grouped = defaultdict(list)
    if versions:
        ranked = (
            select(WorkflowRun.workflow_version_id, NodeRun.node_id, NodeAttempt.started_at, NodeAttempt.completed_at,
                   func.row_number().over(partition_by=(WorkflowRun.workflow_version_id, NodeRun.node_id),
                                          order_by=(NodeAttempt.completed_at.desc(), NodeAttempt.id)).label("rank_no"))
            .select_from(NodeAttempt).join(NodeRun, NodeAttempt.node_run_id == NodeRun.id)
            .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
            .where(WorkflowRun.workflow_version_id.in_(versions), NodeAttempt.status == "completed",
                   NodeAttempt.completed_at > NodeAttempt.started_at, visible_entry("run", NodeRun.run_id))
            .subquery()
        )
        rows = session.execute(select(ranked.c.workflow_version_id, ranked.c.node_id,
                                      ranked.c.started_at, ranked.c.completed_at).where(ranked.c.rank_no <= 40))
        for version, key, start, end in rows:
            grouped[version, key].append((end - start).total_seconds() / 60)
    return grouped


def timing(samples, fallback):
    """Use the observed upper tail only when the group has enough valid timings."""
    duration = predict_duration(samples, fallback)
    high = ceil(sorted(samples)[ceil(0.9 * len(samples)) - 1]) if len(samples) >= 5 else None
    return duration, high, len(samples)


def _remaining(minutes, high, elapsed):
    if elapsed < minutes:
        return ceil(minutes - elapsed)
    if high and elapsed < high:
        return ceil(high - elapsed)
    return None


def _timelines(session, run_ids, versions, definitions, graphs, describe, now, devices):
    """Prepare small, detached timing inputs. No port values or command payloads leave this module."""
    if not run_ids:
        return {}
    timelines = {}
    statement = (
        select(NodeRun, WorkflowRun.status, NodeAttempt.started_at, NodeAttempt.completed_at)
        .options(load_only(NodeRun.id, NodeRun.node_id, NodeRun.run_id, NodeRun.status))
        .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
        .outerjoin(NodeAttempt, and_(NodeAttempt.node_run_id == NodeRun.id, NodeAttempt.attempt == NodeRun.attempt))
        .where(NodeRun.run_id.in_(run_ids), visible_entry("run", NodeRun.run_id))
        .order_by(NodeRun.run_id, NodeRun.node_id)
    )
    routes = {(d["gateway_id"], d["adapter_id"], d["instrument_code"]): d for d in devices.values() if d["managed"]}
    for node, status, started, completed in session.execute(statement):
        version = versions[node.run_id]
        name, parents = graphs[version]
        row = timelines.setdefault(node.run_id, dict(name=name, parents=parents, durations={}, pending={}, future={}, reason=""))
        if status != "running":
            row["reason"] = "流程已暂停或需要核实执行状态"
            continue
        if node.status in {"completed", "skipped"}:
            row["durations"][node.node_id] = 0
            continue
        spec = definitions[version, node.node_id]
        if spec["type"] in {"manual_approval", "condition"}:
            row["reason"] = "等待人工审批或条件分支确定"
        elif node.status == "waiting_resource":
            row["pending"][node.node_id] = node.id
        elif spec["type"] == "join":
            row["durations"][node.node_id] = 0
        else:
            binding = spec.get("executor") or {}
            if binding.get("kind") == "device" and node.status == "waiting_dependencies":
                pair = (binding["gateway_id"], binding["adapter_id"])
                device = routes.get((*pair, spec["config"].get("instrument_code"))) or routes.get((*pair, ""))
                if device:
                    if device["status"] not in {"available", "busy"} or all(t is None for t in device["available"]):
                        row["reason"] = "后续设备不可用或等待回执，暂不能估算"
                    else:
                        row["future"][node.node_id] = device["id"]
            _, minutes, high, _ = describe(node)
            if node.status == "retry_wait" and completed:
                delay = spec.get("retry_policy", {}).get("delay_seconds", 30)
                minutes += max(0, ceil((delay - (now - completed).total_seconds()) / 60))
            elif started:
                minutes = _remaining(minutes, high, max(0, (now - started).total_seconds() / 60))
                if minutes is None:
                    row["reason"] = "已超出预计耗时，等待执行端回执"
            row["durations"][node.node_id] = minutes
    return timelines


def finish_board(board):
    """Combine booked end times and remaining critical paths after each what-if change."""
    timelines = board.pop("_timelines", {})
    board["run_estimates"] = estimate_runs(timelines, board["plan"], board["resources"], board["tasks"])
    if "current" in board:
        current = board["current"]
        current["run_estimates"] = estimate_runs(timelines, current, board["resources"], current["tasks"])
    for tasks in (board["tasks"], board.get("current", {}).get("tasks", [])):
        for task in tasks:
            for key in ("queued_at", "due_at", "manual_duration"):
                task.pop(key, None)
    return board


def _live(session, now):
    pool = snapshot(session)
    alerts, tasks = [], []
    devices = {}
    for device, route in pool.resources:
        devices[device.id] = dict(
            id=device.id, name=route.name, gateway_id=route.gateway_id, adapter_id=route.adapter_id,
            instrument_code=route.instrument_code, capacity=device.capacity, managed=device.enabled,
            status=route.status, configured_status=route.status, available=[0] * device.capacity,
            high_available=[0] * device.capacity, active=[],
        )
        if device.enabled and route.status != "available":
            alerts.append(dict(name=route.name, category="维护中" if route.status == "maintenance" else "设备离线",
                               severity="warning", action="已暂停新派发。请核实设备状态后在设备资源中恢复可用。"))

    diagnostics = session.execute(
        select(NodeRun, WorkflowRun.workflow_version_id)
        .options(load_only(NodeRun.id, NodeRun.node_id, NodeRun.run_id, NodeRun.status, NodeRun.error))
        .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
        .join(WorkflowVersion, WorkflowVersion.id == WorkflowRun.workflow_version_id)
        .where(NodeRun.status.in_(["needs_attention", "failed", "cancel_requested", "waiting_approval", "retry_wait"]),
               visible_entry("run", NodeRun.run_id), visible_entry("workflow", WorkflowVersion.definition_id))
        .order_by(NodeRun.updated_at.desc()).limit(30)
    ).all()
    # Include running workflows even before the next managed node becomes ready.
    recent = dict(session.execute(
        select(WorkflowRun.execution_id, WorkflowRun.workflow_version_id)
        .join(WorkflowVersion, WorkflowVersion.id == WorkflowRun.workflow_version_id)
        .where(WorkflowRun.status.in_(["running", "paused", "needs_attention"]),
               visible_entry("run", WorkflowRun.execution_id), visible_entry("workflow", WorkflowVersion.definition_id))
        .order_by(WorkflowRun.updated_at.desc(), WorkflowRun.execution_id).limit(120)
    ).all())
    versions = {**recent, **{node.run_id: v for node, v in diagnostics}}
    versions.update({node.run_id: run.workflow_version_id for _, node, _, run in pool.waiting})
    if pool.active:
        versions.update(dict(session.execute(select(WorkflowRun.execution_id, WorkflowRun.workflow_version_id)
                             .where(WorkflowRun.execution_id.in_({n.run_id for _, _, n in pool.active}))).all()))
    ids = set(versions.values())
    definitions, graphs = {}, {}
    if ids:
        for version, raw, name in session.execute(
            select(WorkflowVersion.id, WorkflowVersion.graph_json, WorkflowDefinition.name)
            .join(WorkflowDefinition, WorkflowDefinition.id == WorkflowVersion.definition_id)
            .where(WorkflowVersion.id.in_(ids))
        ):
            graph = json.loads(raw)
            parents = {spec["id"]: [] for spec in graph["nodes"]}
            for edge in graph.get("edges", []):
                parents[edge["target"]].append(edge["source"])
            graphs[version] = name, parents
            for spec in graph["nodes"]:
                definitions[version, spec["id"]] = spec

    timing_versions = (set(recent.values()) | {versions[n.run_id] for _, _, n in pool.active}
                       | {r.workflow_version_id for _, _, _, r in pool.waiting})
    durations = timing_samples(session, timing_versions)

    def describe(node):
        key = versions[node.run_id], node.node_id
        spec = definitions[key]
        samples = durations[key]
        default = ceil(spec.get("timeouts", {}).get("execution_seconds", 3600) / 60)
        return spec["label"], *timing(samples, default)

    for node, version in diagnostics:
        spec = definitions[version, node.node_id]
        advice = diagnose(node.status, spec["type"], node.error)
        if node.status == "retry_wait":
            advice.update(category="等待解析重试", action="已收到明确失败回执，将按当前版本的重试策略再次解析。")
        alerts.append(dict(name=spec["label"], run_id=node.run_id, **advice))

    for reservation, attempt, node in pool.active:
        resource = devices[reservation.resource_id]
        label, duration, high, _ = describe(node)
        status = active_status(attempt)
        elapsed = max(0, (now - attempt.started_at).total_seconds() / 60) if attempt.started_at else 0
        remaining = _remaining(duration, high, elapsed)
        overrun = max(0, int(elapsed - duration))
        resource["active"].append(dict(id=reservation.id, name=label, run_id=node.run_id,
                                       status=status, slot=reservation.slot, overrun=overrun))
        resource["available"][reservation.slot - 1] = remaining
        resource["high_available"][reservation.slot - 1] = _remaining(high or duration, None, elapsed)
        if elapsed >= duration:
            alerts.append(dict(name=label, run_id=node.run_id, resource_id=reservation.resource_id,
                               category="执行超过预估", severity="warning",
                               action="请核对执行进度。已按较长耗时重估，超出可估范围时不再预测该并发位的释放时间。"))
        if status in {"terminated", "needs_attention", "cancel_requested"}:
            resource["status"] = "uncertain"
            alerts.append(dict(name=resource["name"], run_id=node.run_id, category="设备占用待核实",
                               severity="warning", action="已保留设备占用。请核实设备已停止且没有待执行的指令。"))
        elif resource["status"] == "available":
            resource["status"] = "busy"

    truncated = False
    for item, node, schedule, run in pool.waiting:
        if schedule.status != "active" or run.status != "running":
            alerts.append(dict(name=node.node_id, run_id=node.run_id, category="暂停排程", severity="info",
                               action="等待所属调度或运行恢复。"))
            continue
        if len(tasks) >= 120:
            truncated = True
            alerts.append(dict(name="队列超出窗口", category="仅供预览", severity="warning",
                               action="仅显示最早就绪的 120 项任务，本次不可应用。"))
            break
        label, duration, high, count = describe(node)
        tasks.append(dict(id=node.id, name=label, run_id=node.run_id, resource_ids=[item.resource_id],
                          duration=item.duration or duration, samples=count, priority=item.priority, ready=0,
                          high_duration=high, duration_source="manual" if item.duration else "history" if count >= 3 else "timeout",
                          deadline_at=item.deadline_at.replace(tzinfo=UTC).isoformat() if item.deadline_at else None,
                          wait=max(0, int((now - item.ready_at).total_seconds() / 60)),
                          deadline=floor((item.deadline_at - now).total_seconds() / 60) if item.deadline_at else None,
                          depends_on=[], position=item.position, queued_at=item.ready_at,
                          due_at=item.deadline_at, manual_duration=item.duration))
    timelines = _timelines(session, set(recent) | {t["run_id"] for t in tasks}, versions,
                           definitions, graphs, describe, now, devices)
    return pool.revision, list(devices.values()), tasks, alerts, truncated, timelines


def read_board(session, mode, now):
    truncated = False
    timelines = {}
    if mode == "live":
        revision, resources, tasks, alerts, truncated, timelines = _live(session, now)
    else:
        if mode == "demo":
            resources, tasks, alerts = demo_data()
        else:
            anchor, resources, tasks, alerts = replay_data(session)
            now = anchor or now
        revision = hashlib.sha256(json.dumps([mode, resources, tasks], sort_keys=True).encode()).hexdigest()
    return dict(mode=mode, revision=revision, anchor=now.replace(tzinfo=UTC), resources=resources,
                tasks=tasks, alerts=alerts, truncated=truncated, _timelines=timelines)
