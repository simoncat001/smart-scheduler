"""Synthetic and historical planning inputs. Neither path manages or dispatches devices."""
from collections import defaultdict
import json
from math import ceil
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import select

from app.workflows.list_deletion import visible_entry
from app.workflows.models import NodeAttempt, NodeRun, WorkflowRun, WorkflowVersion
from app.workflows.schemas import WorkflowGraph


def _resource(key, name, gateway, adapter, instrument, available=0):
    return dict(id=key, name=name, gateway_id=gateway, adapter_id=adapter, instrument_code=instrument,
                status="busy" if available else "available", configured_status="available",
                capacity=1, available=[available], managed=False, active=[])


def demo_data():
    """Three synthetic multi-specimen batches share two XRD systems and four other instruments."""
    resources = [
        _resource("sputter", "磁控溅射", "demo-sputter", "simulator", "magnetron_sputtering"),
        _resource("xrd-1", "XRD 01", "demo-xrd-1", "simulator", "xrd"),
        _resource("xrd-2", "XRD 02", "demo-xrd-2", "simulator", "xrd", 240),
        _resource("eds", "EDS 能谱", "demo-eds", "simulator", "eds"),
        _resource("nano", "纳米压痕", "demo-nano", "simulator", "nanoindentation"),
        _resource("ellipsometer", "光谱椭偏", "demo-ellipsometer", "simulator", "ellipsometer"),
    ]

    def task(key, name, machine, duration, priority, deadline, samples, *parents, ready=0, wait=0, high=None):
        candidates = ["xrd-1", "xrd-2"] if machine == "xrd" else [machine]
        return dict(id=key, name=name, resource_ids=candidates, duration=duration, priority=priority,
                    deadline=deadline, samples=samples, depends_on=list(parents), ready=ready, wait=wait,
                    high_duration=high, run_id=None)

    tasks = [
        # A is shorter, but deferring B also puts its downstream measurements at risk.
        task("a", "A 组 TiZrNbV 制备", "sputter", 120, 5, 600, 11, wait=90),
        task("b", "B 组 TiZrNbV 制备", "sputter", 210, 9, 240, 9, wait=15, high=255),
        # C is ready as soon as A and B finish. An urgent insert has a visible cost even without CP-SAT.
        task("c", "C 组 TiZrNbV 制备", "sputter", 270, 4, 960, 6, ready=330),
        task("ref-xrd", "XRD 复测", "xrd-1", 255, 4, 690, 16, wait=80),
        task("ref-eds", "标样 EDS 面扫", "eds", 135, 6, 270, 12, wait=40),
        task("ref-ell", "硅片椭偏校准", "ellipsometer", 120, 6, 210, 15, wait=10),
        task("a-xrd", "A 组 XRD", "xrd", 210, 6, 810, 10, "a"),
        task("b-xrd", "B 组 XRD", "xrd", 180, 9, 420, 14, "b"),
        task("c-xrd", "C 组 XRD", "xrd", 240, 4, 1220, 8, "c"),
        task("a-eds", "A 组 EDS 面扫", "eds", 150, 6, 850, 9, "a"),
        task("b-eds", "B 组 EDS 面扫", "eds", 180, 8, 500, 8, "b"),
        task("c-eds", "C 组 EDS 面扫", "eds", 150, 4, 1250, 10, "c"),
        task("a-ell", "A 组椭偏测厚", "ellipsometer", 150, 6, 1160, 7, "a", ready=630),
        task("b-ell", "B 组椭偏测厚", "ellipsometer", 120, 8, 550, 11, "b"),
        task("c-ell", "C 组椭偏测厚", "ellipsometer", 180, 6, 1300, 10, "c"),
        task("a-hard", "A 组纳米压痕", "nano", 270, 5, 1250, 6, "a-eds", "a-xrd"),
        task("b-hard", "B 组纳米压痕", "nano", 240, 9, 780, 7, "b-eds", "b-xrd"),
        task("c-hard", "C 组纳米压痕", "nano", 210, 4, 1390, 8, "c-eds", "c-xrd"),
    ]
    alerts = [dict(name="XRD 02 前 4 小时已占用", category="设备占用", severity="info",
                   action="B 组需在第 7 小时前完成衍射测量。可对比两台 XRD 的排队时间。")]
    return resources, tasks, alerts


def _route(command_json, spec):
    """Prefer the actual attempt route. Only return the three resource identifiers."""
    try:
        command = json.loads(command_json)
    except (TypeError, ValueError):
        command = {}
    if not isinstance(command, dict):
        command = {}
    payload = command.get("payload")
    config = payload.get("config") if isinstance(payload, dict) else None
    config = config if isinstance(config, dict) else {}
    binding = spec.executor if spec else None
    gateway = command.get("gateway_id") or (binding.gateway_id if binding else None)
    adapter = command.get("adapter_id") or (binding.adapter_id if binding else None)
    code = config.get("instrument_code", spec.config.get("instrument_code") if spec else "") or ""
    if not all(isinstance(value, str) and value.strip() for value in (gateway, adapter)):
        return None
    return gateway, adapter, code if isinstance(code, str) else ""


def _predecessors(node_id, graph, recorded):
    # Joins, branches and manual gates may have no NodeAttempt. Walk through them
    # to the nearest completed ancestors of the same execution in this replay.
    nodes, parents = graph
    work = list(parents.get(node_id, ()))
    visited = {node_id}
    result = []
    while work:
        key = work.pop()
        if key in visited:
            continue
        visited.add(key)
        if key in recorded:
            result.append(recorded[key])
        elif key in nodes and nodes[key].type in {"join", "condition", "manual_approval"}:
            work.extend(parents.get(key, ()))
    return sorted(result)


def replay_data(session):
    """Replay up to 80 completed attempts using their original release offsets and elapsed times."""
    rows = session.execute(
        select(NodeAttempt.id, NodeAttempt.created_at, NodeAttempt.accepted_at,
               NodeAttempt.started_at, NodeAttempt.completed_at, NodeAttempt.command_json,
               NodeRun.run_id, NodeRun.node_id, WorkflowRun.workflow_version_id)
        .select_from(NodeAttempt)
        .join(NodeRun, NodeRun.id == NodeAttempt.node_run_id)
        .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
        .join(WorkflowVersion, WorkflowVersion.id == WorkflowRun.workflow_version_id)
        .where(NodeAttempt.status == "completed", NodeAttempt.completed_at.is_not(None),
               visible_entry("run", NodeRun.run_id), visible_entry("workflow", WorkflowVersion.definition_id))
        .order_by(NodeAttempt.completed_at.desc(), NodeAttempt.id).limit(80)
    ).all()
    if not rows:
        return None, [], [], []

    versions = {}
    for version_id, graph_json in session.execute(
        select(WorkflowVersion.id, WorkflowVersion.graph_json)
        .where(WorkflowVersion.id.in_({row.workflow_version_id for row in rows}))
    ):
        try:
            graph = WorkflowGraph.model_validate_json(graph_json)
        except ValueError:
            continue
        parents = defaultdict(list)
        for edge in graph.edges:
            parents[edge.target].append(edge.source)
        versions[version_id] = ({node.id: node for node in graph.nodes}, parents)

    routes, records = {}, []
    recorded = defaultdict(dict)
    estimated = 0
    for row in reversed(rows):
        graph = versions.get(row.workflow_version_id, ({}, {}))
        spec = graph[0].get(row.node_id)
        route = _route(row.command_json, spec)
        if not route or row.completed_at < row.created_at:
            continue
        if route not in routes:
            gateway, adapter, code = route
            key = "history-" + uuid5(NAMESPACE_URL, json.dumps(route)).hex
            routes[route] = _resource(key, f"{gateway} · {code or adapter}", gateway, adapter, code)
        start = next(t for t in (row.started_at, row.accepted_at, row.created_at)
                     if t is not None and row.created_at <= t <= row.completed_at)
        estimated += start != row.started_at
        duration = max(1, ceil((row.completed_at - start).total_seconds() / 60))
        recorded[row.run_id][row.node_id] = row.id
        records.append((row, spec.label if spec else row.node_id, graph, routes[route]["id"], duration))

    anchor = min((row.created_at for row, *_ in records), default=None)
    tasks = [
        dict(id=row.id, run_id=row.run_id, name=label, resource_ids=[resource], duration=duration,
             ready=ceil((row.created_at - anchor).total_seconds() / 60), wait=0,
             priority=5, deadline=None, samples=1,
             depends_on=_predecessors(row.node_id, graph, recorded[row.run_id]))
        for row, label, graph, resource, duration in records
    ]
    tasks.sort(key=lambda t: (t["ready"], t["id"]))
    alerts = []
    if records:
        alerts.append(dict(name="历史耗时重排", category="回放说明", severity="info",
                           action="按实际派发间隔和历史耗时重排，每条设备路由按单槽计算。"
                                  "统一优先级为 5，未设截止时间。仅供模拟比较。"))
    if estimated:
        alerts.append(dict(name=f"{estimated} 条记录缺少有效开始时间", category="耗时估算",
                           severity="warning", action="已从接单时间或派发时间起算，耗时可能包含排队时间。"))
    if len(rows) > len(records):
        alerts.append(dict(name=f"跳过 {len(rows) - len(records)} 条异常记录", category="历史数据",
                           severity="warning", action="请核对执行路由和派发、完成时间。"))
    return anchor, list(routes.values()), tasks, alerts
