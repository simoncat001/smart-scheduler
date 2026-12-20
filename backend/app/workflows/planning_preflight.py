"""Preview an unsaved workflow against the queue, without reserving or dispatching anything."""
from graphlib import TopologicalSorter
import json
from math import ceil

from pydantic import Field, TypeAdapter, ValidationError
from sqlalchemy import select

from app.services.exceptions import ConflictError
from app.workflows.definitions import semantic_digest, validate_graph
from app.workflows.list_deletion import visible_entry
from app.workflows.models import DeviceResource, PlanningRoute, WorkflowDefinition, WorkflowVersion
from app.workflows.planning_board import read_board, timing, timing_samples
from app.workflows.planning_queue import project
from app.workflows.planning_resources import installed
from app.workflows.schemas import Identifier, StrictModel, WorkflowGraph


class Preflight(StrictModel):
    workflow_id: str | None = Field(default=None, min_length=1, max_length=36)
    graph: WorkflowGraph
    delay_minutes: int = Field(default=0, ge=0, le=10080)


def _match(routes, gateway, adapter, code):
    return routes.get((gateway, adapter, code)) or routes.get((gateway, adapter, ""))


def device_suggestions(session):
    """Only read route metadata from recent visible drafts. Never return arbitrary config fields."""
    if not installed(session):
        raise ConflictError("请先运行工作流初始化，创建智能调度表")
    occupied = set(session.scalars(select(DeviceResource.id)))
    routes = {tuple(row): True for row in session.execute(
        select(PlanningRoute.gateway_id, PlanningRoute.adapter_id, PlanningRoute.instrument_code))}
    drafts = session.execute(
        select(WorkflowDefinition.name, WorkflowDefinition.draft_graph_json)
        .where(visible_entry("workflow", WorkflowDefinition.id))
        .order_by(WorkflowDefinition.updated_at.desc(), WorkflowDefinition.id).limit(50)
    ).yield_per(5)
    identifier = TypeAdapter(Identifier)
    results = []
    for name, raw in drafts:
        try:
            nodes = json.loads(raw)["nodes"]
        except (TypeError, KeyError, ValueError):
            continue
        if not isinstance(nodes, list):
            continue
        for node in nodes:
            binding = node.get("executor") if isinstance(node, dict) else None
            if not isinstance(binding, dict) or binding.get("kind") != "device":
                continue
            try:
                gateway = identifier.validate_python(binding.get("gateway_id"))
                adapter = identifier.validate_python(binding.get("adapter_id"))
                code = identifier.validate_python(node["config"]["instrument_code"])
            except (TypeError, KeyError, ValidationError):
                continue
            if _match(routes, gateway, adapter, code):
                continue
            routes[gateway, adapter, code] = True
            key, suffix = code, 1
            while key in occupied:
                suffix += 1
                key = f"{code[:63 - len(str(suffix))]}-{suffix}"
            occupied.add(key)
            label = node.get("label")
            results.append(dict(id=key, name=label if isinstance(label, str) and label.strip() else code,
                                workflow_name=name, gateway_id=gateway, adapter_id=adapter, instrument_code=code,
                                managed=False, capacity=1))
            if len(results) >= 100:
                return results
    return results


def _history(session, body):
    if not body.workflow_id:
        return {}
    version = session.scalar(
        select(WorkflowVersion.id)
        .where(WorkflowVersion.definition_id == body.workflow_id,
               WorkflowVersion.digest == semantic_digest(body.graph),
               visible_entry("workflow", WorkflowVersion.definition_id))
        .order_by(WorkflowVersion.version.desc()).limit(1)
    )
    if not version:
        return {}
    return {key: durations for (_, key), durations in timing_samples(session, {version}).items()}


def _describe(graph, devices, history):
    routes = {(d["gateway_id"], d["adapter_id"], d["instrument_code"]): d for d in devices if d["managed"]}
    specs = {n.id: n for n in graph.nodes}
    parents = {key: [] for key in specs}
    for edge in graph.edges:
        if edge.source not in parents[edge.target]:
            parents[edge.target].append(edge.source)
    result = []
    for key in TopologicalSorter(parents).static_order():
        node = specs[key]
        executor = node.executor
        kind = executor.kind if executor else "internal"
        device = None
        reason = {"manual_approval": "等待人工审批", "condition": "运行时才能确定分支"}.get(node.type)
        if kind == "device":
            device = _match(routes, executor.gateway_id, executor.adapter_id, node.config.get("instrument_code", ""))
            if device:
                reason = {"maintenance": "设备维护中", "offline": "设备离线",
                          "uncertain": "设备占用待核实"}.get(device["status"])
                if not reason and all(v is None for v in device["available"]):
                    reason = "设备超出预估时间，等待回执"
        if executor:
            minutes, high, count = timing(history.get(key, []), ceil(node.timeouts.execution_seconds / 60))
            source = "history" if count >= 3 else "timeout"
        else:
            minutes, high, count, source = 0, None, 0, "internal"
        result.append(dict(id=key, name=node.label, kind=kind, depends_on=parents[key], reason=reason,
                           resource_id=device["id"] if device else None, resource_name=device["name"] if device else None,
                           duration=minutes, high_duration=high, samples=count, source=source))
    return result


def _trial(nodes, queue, devices, now, original, delay):
    # Reserve a separate, stable namespace for this hypothetical run. It follows any exact ties.
    draft = [dict(id="~" + n["id"], priority=5, ready=delay, duration=n["duration"],
                  resource_ids=[n["resource_id"]] if n["resource_id"] else [],
                  blocked=bool(n["reason"]), depends_on=["~" + p for p in n["depends_on"]]) for n in nodes]
    proposed = project(queue + draft, devices, now)
    impact = []
    for item in queue:
        key = item["id"]
        if key not in original:
            continue
        before, after = original[key]["end"], proposed[key]["end"]
        if after > before:
            due = item["deadline"]
            impact.append(dict(id=key, name=item["name"], run_id=item["run_id"], before=before, after=after,
                               delay=after - before, newly_late=due is not None and before <= due < after))
    report = []
    for node in nodes:
        entry = proposed.get("~" + node["id"])
        if entry:
            report.append(dict(node, start=entry["start"], end=entry["end"], wait=entry["start"] - entry["ready"]))
        else:
            report.append(dict(node, start=None, end=None, wait=None, reason=node["reason"] or "上游节点完成时间待定"))
    end = None if any(n["end"] is None for n in report) else max(n["end"] for n in report)
    return dict(delay_minutes=delay, end=end, waiting=sum(n["wait"] or 0 for n in report),
                nodes=report, impact=sorted(impact, key=lambda row: -row["delay"]))


def _suggest(report, nodes, queue, devices, now, original):
    """Validate a few concrete alternatives against the same snapshot; never promise global optimality."""
    if report["end"] is None or not (report["impact"] or report["waiting"]):
        return None
    lanes = {n["resource_id"] for n in nodes if n["resource_id"]}
    occupied = [row for row in original.values() if row["resource_id"] in lanes]
    candidates = {n["start"] for n in report["nodes"] if n["wait"] and not n["depends_on"]}
    if occupied:
        candidates.update([max(r["start"] for r in occupied) + 1, max(r["end"] for r in occupied)])
    candidates.update(report["delay_minutes"] + n["wait"] for n in report["nodes"] if n["wait"])
    valid = sorted(t for t in candidates if report["delay_minutes"] < t <= 10080)
    choices = []
    for start in sorted(set(valid[:3] + valid[-2:])):
        option = _trial(nodes, queue, devices, now, original, start)
        if option["impact"]:
            continue
        if report["impact"] or (option["end"] <= report["end"] and option["waiting"] < report["waiting"]):
            choices.append({key: option[key] for key in ("delay_minutes", "end", "waiting")})
    return min(choices, key=lambda r: (r["end"], r["waiting"], r["delay_minutes"]), default=None)


def preflight(session, body, now):
    validate_graph(body.graph)
    data = read_board(session, "live", now)
    if data["truncated"]:
        raise ConflictError("就绪任务超过 120 项，无法可靠预演。请在智能调度中查看队列。")
    history = _history(session, body)
    session.rollback()
    devices, queue = data["resources"], data["tasks"]
    nodes = _describe(body.graph, devices, history)
    original = project(queue, devices, now)
    report = _trial(nodes, queue, devices, now, original, body.delay_minutes)
    suggestion = _suggest(report, nodes, queue, devices, now, original)
    managed = sum(n["resource_id"] is not None for n in nodes)
    return dict(report, anchor=data["anchor"], managed=managed, suggestion=suggestion,
                unmanaged=sum(n["kind"] == "device" for n in nodes) - managed)
