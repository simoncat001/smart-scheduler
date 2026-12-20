"""Two-level runtime parameters; no equipment or broker access."""
import json

from pydantic import TypeAdapter
from sqlalchemy import select

from app.models import Schedule, utcnow
from app.services.exceptions import NotFoundError
from app.workflows.schemas import NodeRuntimeParams, WorkflowGraph


def resolve_runtime_params(graph, overrides):
    overrides = TypeAdapter(NodeRuntimeParams).validate_python(overrides, strict=True)
    nodes = {node.id: node for node in graph.nodes if node.executor is not None}
    if overrides.keys() - nodes.keys():
        raise ValueError("runtime parameters reference an unknown executor node")
    # One key is one setting: nested objects are replaced, not recursively merged.
    resolved = {key: {**node.runtime_params, **overrides.get(key, {})} for key, node in nodes.items()}
    TypeAdapter(NodeRuntimeParams).validate_python(resolved, strict=True)
    if len(json.dumps(resolved, allow_nan=False).encode("utf-8")) > 1_000_000:
        raise ValueError("runtime parameter snapshot exceeds 1 MB")
    return resolved


class RuntimeParameterService:
    def __init__(self, session):
        self.session = session

    def _configuration(self, schedule_id):
        from app.workflows.models import WorkflowVersion
        from app.workflows.ownership import bound_version_id

        schedule = self.session.scalar(select(Schedule).where(Schedule.id == schedule_id)
            .with_for_update().execution_options(populate_existing=True))
        if schedule is None:
            raise NotFoundError("schedule not found")
        version_id = bound_version_id(self.session, schedule_id, lock=True)
        version = self.session.get(WorkflowVersion, version_id) if version_id else None
        if version is None:
            raise NotFoundError("workflow binding not found")
        return schedule, version, WorkflowGraph.model_validate_json(version.graph_json)

    def read(self, schedule_id):
        schedule, version, graph = self._configuration(schedule_id)
        overrides = json.loads(schedule.payload or "{}").get("node_runtime_params", {})
        effective = resolve_runtime_params(graph, overrides)
        return {"schedule_id": schedule.id, "workflow_version_id": version.id,
                "node_runtime_params": overrides,
                "nodes": [{"id": node.id, "label": node.label, "defaults": node.runtime_params,
                           "effective": effective[node.id]} for node in graph.nodes if node.executor]}

    def update(self, schedule_id, overrides):
        schedule, _, graph = self._configuration(schedule_id)
        resolve_runtime_params(graph, overrides)
        payload = json.loads(schedule.payload or "{}")
        payload["node_runtime_params"] = overrides
        schedule.payload = json.dumps(payload, allow_nan=False, separators=(",", ":"), sort_keys=True)
        schedule.updated_at = utcnow()
        self.session.flush()
        return self.read(schedule_id)
