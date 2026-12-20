"""Read-only node instances and immutable per-attempt execution snapshots."""
from datetime import timezone
import json

from sqlalchemy import select

from app.services.exceptions import NotFoundError
from app.workflows.models import NodeAttempt, NodeRun, WorkflowRun, WorkflowVersion
from app.workflows.schemas import WorkflowGraph


def utc_timestamp(value):
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc).isoformat() if value.tzinfo is None else value.astimezone(timezone.utc).isoformat()


def node_record_read(session, execution_id: str, node_run_id: str) -> dict:
    row = session.execute(
        select(NodeRun, WorkflowVersion)
        .select_from(NodeRun)
        .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
        .join(WorkflowVersion, WorkflowVersion.id == WorkflowRun.workflow_version_id)
        .where(NodeRun.id == node_run_id, NodeRun.run_id == execution_id)
    ).one_or_none()
    if row is None:
        raise NotFoundError("node run not found in this workflow run")
    node, version = row
    graph = WorkflowGraph.model_validate_json(version.graph_json)
    spec = next(item for item in graph.nodes if item.id == node.node_id)
    attempts = session.scalars(select(NodeAttempt).where(NodeAttempt.node_run_id == node.id).order_by(NodeAttempt.attempt))
    records = []
    for attempt in attempts:
        command = json.loads(attempt.command_json)
        payload = command.get("payload", {})
        records.append({
            "attempt_id": attempt.id, "attempt": attempt.attempt, "command_id": attempt.command_id,
            "status": attempt.status, "error": attempt.error,
            "gateway_id": command.get("gateway_id"), "adapter_id": command.get("adapter_id"),
            "operation": payload.get("operation"),
            "inputs": json.loads(attempt.inputs_json), "outputs": json.loads(attempt.outputs_json),
            "config": payload.get("config", {}), "runtime_params": payload.get("runtime_params", {}),
            **{key: utc_timestamp(getattr(attempt, key)) for key in
               ("created_at", "accepted_at", "started_at", "completed_at", "updated_at")},
        })
    return {
        "run_id": node.run_id, "workflow_id": version.definition_id,
        "workflow_version_id": version.id, "version": version.version,
        "node_run_id": node.id, "node_id": node.node_id, "status": node.status,
        "current_attempt": node.attempt, "created_at": utc_timestamp(node.created_at),
        "updated_at": utc_timestamp(node.updated_at), "error": node.error,
        "outputs": json.loads(node.outputs_json),
        "definition": spec.model_dump(mode="json", by_alias=True), "attempts": records,
    }
