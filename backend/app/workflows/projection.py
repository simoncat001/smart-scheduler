import json
from collections import Counter, defaultdict

from sqlalchemy import and_, select

from app.services.exceptions import NotFoundError
from app.workflows.list_deletion import visible_entry
from app.workflows.models import NodeAttempt, NodeRun, WorkflowRun, WorkflowVersion
from app.workflows.protocol import OPERATIONS
from app.workflows.schemas import WorkflowGraph


def _instrument_counts(graph):
    return Counter(node.config["instrument_code"] for node in graph.nodes if node.config.get("instrument_code"))


def workflow_projection(session, execution_id):
    run = session.get(WorkflowRun, execution_id)
    if run is None:
        raise NotFoundError("workflow run not found")
    version = session.get(WorkflowVersion, run.workflow_version_id)
    graph = WorkflowGraph.model_validate_json(version.graph_json)
    states = {node.node_id: node for node in session.scalars(select(NodeRun).where(NodeRun.run_id == execution_id))}
    counts = _instrument_counts(graph)
    unique_instruments = {node.config["instrument_code"]: (node, states[node.id]) for node in graph.nodes
                          if node.config.get("instrument_code") and counts[node.config["instrument_code"]] == 1}
    steps = []
    for spec in graph.nodes:
        if spec.executor is None and spec.type not in {"manual_approval", "inference_analysis"}:
            continue
        node = states[spec.id]
        code = spec.config.get("instrument_code", spec.id)
        if counts.get(code, 0) > 1:
            code = spec.id
        steps.append({"code": code, "node_id": spec.id, "title": spec.label,
                      "output": next(iter(spec.outputs), "result"),
                      "status": ("completed" if node.status == "completed" else
                                 "skipped" if node.status == "skipped" else
                                 "current" if node.status in {"queued", "accepted", "running", "collecting", "waiting_approval", "cancel_requested"} else
                                 "pending")})
    active = [step for step in steps if step["status"] != "skipped"]
    missing = [{"code": step["code"], "title": step["title"]} for step in active if step["status"] != "completed"]
    current = next((step for step in active if step["status"] == "current"), None)
    completed = sum(step["status"] == "completed" for step in active)
    progress = {"workflow_kind": "configured_workflow", "workflow_version_id": run.workflow_version_id,
                "steps": steps, "current_step": current["code"] if current else None,
                "current_output": current["output"] if current else None, "missing_steps": missing,
                "completed_count": completed, "total_steps": len(active),
                "completion_ratio": round(completed / len(active), 3) if active else float(run.status == "completed"),
                "is_complete": run.status == "completed"}
    return run, graph, states, unique_instruments, progress


def _runtime_node(node, spec, messaging_version, command_json, started_at):
    operation = OPERATIONS.get(spec.type) if messaging_version == 2 else None
    stage = "started" if node.status == "running" else node.status
    name = None
    if operation and command_json is not None and stage in {
        "accepted", "started", "collecting", "completed", "failed", "cancelled", "needs_attention"
    }:
        from app.workflows.lifecycle import expected_business_event
        from app.workflows.schemas import MessageEnvelope

        name = expected_business_event(MessageEnvelope.model_validate_json(command_json), f"node.{stage}")
    return {
        "node_run_id": node.id, "node_id": node.node_id, "status": node.status,
        "attempt": node.attempt, "error": node.error, "operation": operation,
        "business_event": name, "completion_policy": spec.completion_policy, "started_at": started_at,
        "outputs": {key: value for key, value in json.loads(node.outputs_json).items() if key != "__route__"},
    }


def workflow_runtime_batch(session, execution_ids, *, workflow_id: str | None = None):
    """Read runtime views and unambiguous instrument codes, keyed by workflow execution ID."""
    if not execution_ids:
        return {}, {}
    statement = select(WorkflowRun).where(WorkflowRun.execution_id.in_(execution_ids))
    if workflow_id is not None:
        statement = statement.join(WorkflowVersion).where(
            WorkflowVersion.definition_id == workflow_id, visible_entry("run", WorkflowRun.execution_id)
        )
    runs = list(session.scalars(statement))
    if not runs:
        return {}, {}

    # Multiple rounds can share a large immutable graph. Fetch and validate each version once.
    by_version = defaultdict(list)
    for run in runs:
        by_version[run.workflow_version_id].append(run)
    versions = {version.id: version for version in session.scalars(
        select(WorkflowVersion).where(WorkflowVersion.id.in_(list(by_version)))
    )}

    # The history endpoint reads all attempts. Monitoring only needs the current one, if any.
    nodes = defaultdict(list)
    for node, command_json, started_at in session.execute(
        select(NodeRun, NodeAttempt.command_json, NodeAttempt.started_at)
        .outerjoin(NodeAttempt, and_(NodeAttempt.node_run_id == NodeRun.id, NodeAttempt.attempt == NodeRun.attempt))
        .where(NodeRun.run_id.in_([run.execution_id for run in runs]))
        .order_by(NodeRun.run_id, NodeRun.node_id)
    ):
        nodes[node.run_id].append((node, command_json, started_at))

    runtimes, instruments = {}, {}
    for version_id, group in by_version.items():
        version = versions[version_id]
        graph = WorkflowGraph.model_validate_json(version.graph_json)
        specs = {spec.id: spec for spec in graph.nodes}
        codes = frozenset(code for code, count in _instrument_counts(graph).items() if count == 1)
        for run in group:
            instruments[run.execution_id] = codes
            runtimes[run.execution_id] = {
                "run_id": run.execution_id, "workflow_version_id": version.id,
                "definition_id": version.definition_id, "workflow_id": version.definition_id,
                "version": version.version, "graph": json.loads(version.graph_json), "status": run.status,
                "nodes": [
                    _runtime_node(node, specs[node.node_id], graph.messaging_version, command_json, started_at)
                    for node, command_json, started_at in nodes[run.execution_id]
                ],
            }
    return runtimes, instruments


def workflow_runtime_read(session, execution_id: str, *, workflow_id: str | None = None) -> dict:
    runtimes, _ = workflow_runtime_batch(session, [execution_id], workflow_id=workflow_id)
    if execution_id not in runtimes:
        raise NotFoundError("workflow run not found")
    return runtimes[execution_id]
