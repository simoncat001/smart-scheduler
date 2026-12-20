from collections.abc import Callable
import json
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import Field, JsonValue, field_validator, model_validator
from sqlalchemy.orm import Session
from sqlalchemy import func, select

from app.models import utcnow
from app.services.exceptions import ConflictError, DomainError, NotFoundError
from app.workflows.definitions import DefinitionService, validate_graph
from app.workflows.models import MessageInbox, MessageOutbox, WorkflowDefinition, WorkflowScheduleBinding, WorkflowVersion
from app.workflows.list_deletion import WorkflowListDeletionService, visible_entry
from app.workflows.operations import OperationService
from app.workflows.projection import workflow_runtime_read
from app.workflows.registry import NODE_TYPES
from app.workflows.schemas import DraftGraph, Identifier, NodeRuntimeParams, StrictModel, WorkflowGraph
from app.workflows.templates import default_materials_graph, experiment_collect_parse_graph, ellipsometer_test_graph


class DraftCreate(StrictModel):
    name: str = Field(min_length=1, max_length=120)
    graph: DraftGraph


class EllipsometerRunRequest(StrictModel):
    request_id: str = Field(min_length=1, max_length=128)
    experiment_gateway: Identifier = "ellipsometer-01"
    parser_gateway: Identifier = "ellipsometer-parser-01"
    node_runtime_params: NodeRuntimeParams = Field(default_factory=dict)
    graph: WorkflowGraph | None = None

    @field_validator("request_id")
    @classmethod
    def not_blank(cls, value):
        if not value.strip():
            raise ValueError("request_id must not be blank")
        return value


class RevisionRequest(StrictModel):
    revision: int = Field(ge=1)


class RuntimeParameterRequest(StrictModel):
    node_runtime_params: NodeRuntimeParams


class WorkflowRunRequest(RevisionRequest):
    request_id: str = Field(min_length=1, max_length=128, pattern=r"\S")
    node_runtime_params: NodeRuntimeParams = Field(default_factory=dict)


class TerminationRequest(StrictModel):
    request_id: str = Field(min_length=1, max_length=128, pattern=r"\S")
    confirmation_token: str = Field(pattern=r"^[a-f0-9]{64}$")
    acknowledge_dispatched: bool = False


class DraftSave(RevisionRequest):
    graph: DraftGraph
    name: str | None = Field(default=None, min_length=1, max_length=120)


class OperationRequest(StrictModel):
    action: Literal["approve", "retry", "cancel"]
    request_id: str = Field(min_length=1, max_length=128)
    actor: str = Field(min_length=1, max_length=120)
    reason: str = Field(min_length=1, max_length=1000)
    attempt: int | None = Field(default=None, ge=1, le=10)
    outputs: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def bounded_request(self):
        if len(self.model_dump_json().encode()) > 1_000_000:
            raise ValueError("operator request exceeds 1 MB")
        return self

    @field_validator("actor", "reason", "request_id")
    @classmethod
    def not_blank(cls, value):
        if not value.strip():
            raise ValueError("operator identity, reason and request ID must not be blank")
        return value


def _draft_read(row):
    return {"id": row.id, "name": row.name, "revision": row.revision,
            "graph": json.loads(row.draft_graph_json), "created_at": row.created_at, "updated_at": row.updated_at}


def _version_read(row):
    return {"id": row.id, "definition_id": row.definition_id, "version": row.version,
            "digest": row.digest, "graph": json.loads(row.graph_json), "created_at": row.created_at}


def _definition(session, definition_id):
    row = session.get(WorkflowDefinition, definition_id)
    from app.workflows.list_deletion import is_deleted
    if row is None or is_deleted(session, "workflow", definition_id):
        raise NotFoundError("workflow definition not found")
    return row


class WorkflowBindingRequest(StrictModel):
    workflow_version_id: str = Field(min_length=36, max_length=36)

    @field_validator("workflow_version_id")
    @classmethod
    def canonical_uuid(cls, value):
        if str(UUID(value)) != value:
            raise ValueError("version ID must be a canonical UUID")
        return value


def _http_error(error):
    return HTTPException(status_code=404 if isinstance(error, NotFoundError) else
                         409 if isinstance(error, ConflictError) else 400, detail=str(error))


def build_workflow_router(session_dependency: Callable, *, topic_prefix="scheduler") -> APIRouter:
    router = APIRouter(prefix="/api/v1", tags=["workflows"])

    @router.get("/workflow-types")
    def read_types():
        return [{"type": entry.name, "type_version": entry.version,
                 "config_schema": entry.config_schema.model_json_schema(),
                 "executor_kind": entry.executor_kind, "adapter_ids": sorted(entry.adapter_ids)}
                for entry in NODE_TYPES.values()]

    @router.get("/workflow-templates/materials")
    def read_template():
        return {"name": "Materials characterization", "graph": default_materials_graph().model_dump(mode="json", by_alias=True)}

    @router.get("/workflow-templates/experiment-data")
    def read_business_template():
        return {"name": "Experiment collection parsing (simulation)",
                "graph": experiment_collect_parse_graph().model_dump(mode="json", by_alias=True)}

    @router.get("/test-flows/ellipsometer")
    def read_ellipsometer_test():
        return {"name": "椭偏仪单次测试", "graph": ellipsometer_test_graph().model_dump(mode="json", by_alias=True)}

    @router.post("/test-flows/ellipsometer/runs", status_code=201)
    def start_ellipsometer_test(request: EllipsometerRunRequest, session: Session = Depends(session_dependency)):
        from app.workflows.ellipsometer_test import EllipsometerTestService

        try:
            result = EllipsometerTestService(session, topic_prefix).start(
                request.request_id, request.experiment_gateway, request.parser_gateway, utcnow(),
                node_runtime_params=request.node_runtime_params, graph=request.graph)
            session.commit()
            return result
        except (DomainError, ValueError) as error:
            raise _http_error(error) from error

    @router.post("/workflows", status_code=201)
    def create_draft(request: DraftCreate, session: Session = Depends(session_dependency)):
        try:
            row = DefinitionService(session).create(request.name, request.graph)
            session.commit()
            return _draft_read(row)
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/workflows")
    def list_drafts(limit: int = Query(default=100, ge=1, le=500), offset: int = Query(default=0, ge=0),
                    summary: bool = False, session: Session = Depends(session_dependency)):
        rows = list(session.scalars(select(WorkflowDefinition).where(visible_entry("workflow", WorkflowDefinition.id))
                    .order_by(WorkflowDefinition.updated_at.desc(), WorkflowDefinition.id).offset(offset).limit(limit)))
        if summary:
            from app.workflows.runs import workflow_summaries
            return workflow_summaries(session, rows)
        return [_draft_read(row) for row in rows]

    @router.get("/workflows/{definition_id}/runs")
    def list_runs(definition_id: str, limit: int = Query(default=100, ge=1, le=500),
                  offset: int = Query(default=0, ge=0), session: Session = Depends(session_dependency)):
        from app.workflows.runs import WorkflowRunService
        try:
            return WorkflowRunService(session, topic_prefix).list(definition_id, limit, offset)
        except DomainError as error:
            raise _http_error(error) from error

    @router.delete("/workflows/{definition_id}/runs/{run_id}", status_code=204)
    def delete_run(definition_id: str, run_id: str, session: Session = Depends(session_dependency)):
        try:
            WorkflowListDeletionService(session).run(definition_id, run_id)
            session.commit()
            return Response(status_code=204)
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/workflows/{definition_id}/runs/{run_id}/termination-preview")
    def termination_preview(definition_id: str, run_id: str, session: Session = Depends(session_dependency)):
        from app.workflows.termination import WorkflowTerminationService
        try:
            return WorkflowTerminationService(session, topic_prefix).preview(definition_id, run_id)
        except DomainError as error:
            raise _http_error(error) from error

    @router.post("/workflows/{definition_id}/runs/{run_id}/terminate")
    def terminate_run(definition_id: str, run_id: str, request: TerminationRequest,
                      session: Session = Depends(session_dependency)):
        from app.workflows.termination import WorkflowTerminationService
        try:
            result = WorkflowTerminationService(session, topic_prefix).terminate(definition_id, run_id, request, utcnow())
            session.commit()
            return result
        except DomainError as error:
            raise _http_error(error) from error

    @router.post("/workflows/{definition_id}/runs", status_code=201)
    def start_run(definition_id: str, request: WorkflowRunRequest, session: Session = Depends(session_dependency)):
        from app.workflows.runs import WorkflowRunService
        try:
            result = WorkflowRunService(session, topic_prefix).start(definition_id, request.revision,
                request.request_id, utcnow(), node_runtime_params=request.node_runtime_params)
            session.commit()
            return result
        except (DomainError, ValueError) as error:
            raise _http_error(error) from error

    @router.get("/workflows/{definition_id}/runs/{run_id}")
    def read_run(definition_id: str, run_id: str, session: Session = Depends(session_dependency)):
        from app.workflows.runs import WorkflowRunService
        try:
            return WorkflowRunService(session, topic_prefix).read(definition_id, run_id)
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/workflows/{definition_id}")
    def read_draft(definition_id: str, session: Session = Depends(session_dependency)):
        try:
            return _draft_read(_definition(session, definition_id))
        except DomainError as error:
            raise _http_error(error) from error

    @router.put("/workflows/{definition_id}")
    def save_draft(definition_id: str, request: DraftSave, session: Session = Depends(session_dependency)):
        try:
            row = DefinitionService(session).save(definition_id, request.revision, request.graph, name=request.name)
            session.commit()
            return _draft_read(row)
        except DomainError as error:
            raise _http_error(error) from error

    @router.delete("/workflows/{definition_id}", status_code=204)
    def delete_draft(definition_id: str, revision: int = Query(ge=1), session: Session = Depends(session_dependency)):
        try:
            WorkflowListDeletionService(session).workflow(definition_id, revision)
            session.commit()
            return Response(status_code=204)
        except DomainError as error:
            raise _http_error(error) from error

    @router.post("/workflows/{definition_id}/validate")
    def validate_draft(definition_id: str, request: RevisionRequest, session: Session = Depends(session_dependency)):
        try:
            row = DefinitionService(session)._lock_definition(definition_id, request.revision)
            validate_graph(DraftGraph.model_validate_json(row.draft_graph_json))
            return {"valid": True, "revision": row.revision}
        except DomainError as error:
            raise _http_error(error) from error

    @router.post("/workflows/{definition_id}/publish", status_code=201)
    def publish_draft(definition_id: str, request: RevisionRequest, session: Session = Depends(session_dependency)):
        try:
            row = DefinitionService(session).publish(definition_id, request.revision)
            session.commit()
            return _version_read(row)
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/workflows/{definition_id}/versions")
    def list_versions(definition_id: str, session: Session = Depends(session_dependency)):
        try:
            _definition(session, definition_id)
            return [_version_read(row) for row in session.scalars(select(WorkflowVersion)
                .where(WorkflowVersion.definition_id == definition_id).order_by(WorkflowVersion.version.desc()))]
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/workflows/{definition_id}/versions/{version_id}")
    def read_version(definition_id: str, version_id: str, session: Session = Depends(session_dependency)):
        row = session.get(WorkflowVersion, version_id)
        from app.workflows.list_deletion import is_deleted
        if row is None or row.definition_id != definition_id or is_deleted(session, "workflow", definition_id):
            raise HTTPException(status_code=404, detail="workflow version not found")
        return _version_read(row)

    @router.put("/schedules/{schedule_id}/workflow")
    def bind_workflow(schedule_id: str, request: WorkflowBindingRequest, session: Session = Depends(session_dependency)):
        try:
            binding = DefinitionService(session).bind(schedule_id, request.workflow_version_id)
            session.commit()
            return {"schedule_id": binding.schedule_id, "workflow_version_id": binding.workflow_version_id}
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/schedules/{schedule_id}/workflow")
    def read_binding(schedule_id: str, session: Session = Depends(session_dependency)):
        binding = session.get(WorkflowScheduleBinding, schedule_id)
        if binding is None:
            raise HTTPException(status_code=404, detail="workflow binding not found")
        return {"schedule_id": binding.schedule_id, "workflow_version_id": binding.workflow_version_id}

    @router.get("/schedules/{schedule_id}/workflow/parameters")
    def read_runtime_parameters(schedule_id: str, session: Session = Depends(session_dependency)):
        from app.workflows.parameters import RuntimeParameterService

        try:
            return RuntimeParameterService(session).read(schedule_id)
        except (DomainError, ValueError) as error:
            raise _http_error(error) from error

    @router.put("/schedules/{schedule_id}/workflow/parameters")
    def save_runtime_parameters(schedule_id: str, request: RuntimeParameterRequest,
                                session: Session = Depends(session_dependency)):
        from app.workflows.parameters import RuntimeParameterService

        try:
            result = RuntimeParameterService(session).update(schedule_id, request.node_runtime_params)
            session.commit()
            return result
        except (DomainError, ValueError) as error:
            raise _http_error(error) from error

    @router.get("/executions/{execution_id}/context")
    def execution_context(execution_id: UUID, command_id: UUID | None = None, package_id: UUID | None = None,
                          session: Session = Depends(session_dependency)):
        from app.workflows.run_context import read_run_context

        try:
            return read_run_context(session, str(execution_id), str(command_id) if command_id else None,
                                    str(package_id) if package_id else None)
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/executions/{execution_id}/workflow")
    def read_workflow(execution_id: str, session: Session = Depends(session_dependency)):
        try:
            return workflow_runtime_read(session, execution_id)
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/executions/{execution_id}/workflow/nodes/{node_run_id}")
    def read_node_record(execution_id: str, node_run_id: str, session: Session = Depends(session_dependency)):
        from app.workflows.node_records import node_record_read

        try:
            return node_record_read(session, execution_id, node_run_id)
        except DomainError as error:
            raise _http_error(error) from error

    @router.post("/workflow-nodes/{node_run_id}/operations")
    def operate_node(node_run_id: str, request: OperationRequest, session: Session = Depends(session_dependency)):
        try:
            result = OperationService(session, topic_prefix).apply(node_run_id, request, utcnow())
            session.commit()
            return result
        except DomainError as error:
            raise _http_error(error) from error

    @router.get("/messaging/health")
    def messaging_health(request: Request, session: Session = Depends(session_dependency)):
        from app.workflows.heartbeats import worker_health

        outbox = dict(session.execute(select(MessageOutbox.status, func.count()).group_by(MessageOutbox.status)).all())
        inbox = dict(session.execute(select(MessageInbox.status, func.count())
            .where(MessageInbox.handler != "worker-heartbeat").group_by(MessageInbox.status)).all())
        controller = getattr(request.app.state, "messaging", None)
        embedded = controller.health() if controller is not None else {
            "enabled": False, "state": "disabled", "owner": False, "error": None,
            "topics": {"status": "unknown", "count": 0},
            "broker": {"status": "unknown", "reason": "no live broker probe performed"},
        }
        return {"outbox": {**dict.fromkeys(["pending", "publishing", "sent", "expired"], 0), **outbox},
                "inbox": {**dict.fromkeys(["applied", "ignored_stale", "quarantined"], 0), **inbox},
                "broker": embedded["broker"], "embedded": embedded,
                "timeout_monitor": request.app.state.timeout_monitor.health() if hasattr(request.app.state, "timeout_monitor") else {"enabled": False, "state": "disabled"},
                "workers": worker_health(session, topic_prefix=topic_prefix)}

    return router
