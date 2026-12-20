"""Read numeric measurements from immutable workflow attempts, never external artifacts."""
import json
import math

from sqlalchemy import and_, func, select

from app.services.data_packages import VALIDATED_STATUSES
from app.workflows.list_deletion import visible_entry
from app.workflows.models import NodeAttempt, NodeRun, WorkflowRun, WorkflowVersion


def _as_object(value):
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    return value


def _field(root, name, evidence):
    """Resolve a dotted path or an unambiguous field. Never descend into sample arrays."""
    path = name.split(".")
    if len(path) == 1:
        found = None
        pending = [(root, [])]
        while pending:
            obj, prefix = pending.pop()
            if name in obj:
                if found is not None:
                    raise ValueError("ambiguous measurement")
                found = prefix + [name]
            pending.extend((child, prefix + [key]) for key, child in obj.items() if isinstance(child, dict))
        if not found:
            raise ValueError("missing measurement")
        path = found
    value, unit = root, None
    for key in path:
        parent = _as_object(value)
        evidence.append(parent)
        unit = parent.get("unit", unit)
        value = parent.get(key)
    if type(value) not in (int, float) or not math.isfinite(value) or abs(value) > 1e100:
        raise ValueError("expected a finite numeric measurement")
    return float(value), (path, unit)


def _extract(row, metric, parameters):
    command = _as_object(json.loads(row.command_json))
    for key in ("run_id", "node_id", "node_run_id", "attempt", "command_id", "workflow_version_id"):
        if key in command and command[key] != getattr(row, key):
            raise ValueError("inconsistent command identity")
    payload = _as_object(command["payload"])
    if command.get("adapter_id") == "simulator" or payload.get("node_type") == "inference_analysis":
        raise ValueError("not a measured result")
    context = _as_object(payload.get("execution_context", {}))
    config = _as_object(payload.get("config", {}))
    snapshot = _as_object(context.get("resolved_runtime_params", {})).get(row.node_id)
    params = _as_object(payload.get("runtime_params", snapshot))
    if snapshot is not None and params != snapshot:
        raise ValueError("contradictory parameter snapshots")

    evidence = [context, config]
    if payload.get("node_type") == "data_parse":
        inputs = _as_object(payload.get("inputs", {}))
        evidence.extend(item for item in inputs.values() if isinstance(item, dict))
    value, output_path = _field(_as_object(json.loads(row.outputs_json)), metric, evidence)
    fields = {key: _field(params, key, evidence) for key in parameters}
    # Require all identifiers on the selected paths to agree with this command.
    identity = {"run_id": row.run_id}
    for parent in evidence:
        for item in (parent, _as_object(parent.get("metadata", {}))):
            if item.get("simulated") or (
                "validation_status" in item and item["validation_status"] not in VALIDATED_STATUSES
            ):
                raise ValueError("unverified measurement")
            for key in ("run_id", "sample_id", "experiment_batch_id", "instrument_code", "component_id"):
                if item.get(key) is not None and identity.setdefault(key, item[key]) != item[key]:
                    raise ValueError("different measurement identities")
    scope = (
        row.definition_id, row.node_id, payload.get("node_type"), identity.get("instrument_code"),
        identity.get("component_id"), config.get("parser_id"), output_path, [path for _, path in fields.values()],
    )
    return scope, {"parameters": {key: number for key, (number, _) in fields.items()}, "value": value}


def observations(session, metric: str, parameters: list[str]) -> list[dict]:
    """Use the most recent compatible scope, optionally qualified as [workflow/]node:field."""
    selector, colon, field = metric.strip().rpartition(":")
    workflow, slash, node = selector.rpartition("/")
    if (not field or not 1 <= len(parameters) <= 12 or len(set(parameters)) != len(parameters)
            or (colon and not node) or (slash and not workflow)
            or any(not all(name.split(".")) for name in [field, *parameters])):
        return []
    statement = (
        select(WorkflowVersion.definition_id, WorkflowRun.workflow_version_id, NodeRun.run_id, NodeRun.node_id,
               NodeAttempt.node_run_id, NodeAttempt.attempt, NodeAttempt.command_id,
               NodeAttempt.command_json, NodeAttempt.outputs_json)
        .select_from(NodeAttempt)
        .join(NodeRun, and_(NodeRun.id == NodeAttempt.node_run_id, NodeRun.attempt == NodeAttempt.attempt))
        .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
        .join(WorkflowVersion, WorkflowVersion.id == WorkflowRun.workflow_version_id)
        .where(NodeRun.status == "completed", NodeAttempt.status == "completed",
               visible_entry("workflow", WorkflowVersion.definition_id), visible_entry("run", NodeRun.run_id))
        .order_by(func.coalesce(NodeAttempt.completed_at, NodeAttempt.updated_at).desc(), NodeAttempt.id)
        .execution_options(yield_per=16)
    )
    if node:
        statement = statement.where(NodeRun.node_id == node)
    if workflow:
        statement = statement.where(WorkflowVersion.definition_id == workflow)
    result, selected = [], None
    with session.execute(statement) as rows:
        for row in rows:
            try:
                scope, point = _extract(row, field, parameters)
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                # A nonmatching, malformed or ambiguous historical row is not an observation.
                continue
            if selected is None:
                selected = scope
            if selected == scope:
                result.append(point)
                if len(result) == 200:
                    break
    return result
