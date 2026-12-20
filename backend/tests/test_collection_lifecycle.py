from datetime import UTC, timedelta
import json

import pytest
from sqlalchemy import select

from app.database import Database
from app.services.exceptions import ConflictError
from app.workflows.engine import WorkflowEngine
from app.workflows.models import NodeAttempt, MessageOutbox
from app.workflows.protocol import event_payload
from app.workflows.schemas import WorkflowGraph, MessageEnvelope, EventDisposition
from workflow_fixtures import NOW, make_execution, command_for, node_run, outboxes


def collection_graph():
    port = {"schema": {"type": "object", "minProperties": 1}}
    return WorkflowGraph.model_validate({"messaging_version": 2, "nodes": [
        {"id": "experiment", "type": "instrument_task", "label": "椭偏仪实验执行", "completion_policy": "collection",
         "config": {"instrument_code": "ellipsometer"},
         "executor": {"kind": "device", "gateway_id": "ellipsometer-01", "adapter_id": "simulator"},
         "outputs": {"package": port}},
        {"id": "parse", "type": "data_parse", "label": "数据解析", "completion_policy": "collection",
         "config": {"parser_id": "manage_db"},
         "executor": {"kind": "compute", "gateway_id": "parser-01", "adapter_id": "manage_db"},
         "inputs": {"package": port}, "outputs": {"result": port}},
    ], "edges": [{"source": "experiment", "target": "parse", "source_port": "package", "target_port": "package"}]})


@pytest.fixture
def session(tmp_path):
    db = Database(f"sqlite:///{tmp_path / 'collection-lifecycle.db'}")
    db.create_schema()
    with db.session_factory() as session:
        yield session
    db.dispose()


def start(session):
    execution, version = make_execution(session, collection_graph())
    WorkflowEngine(session, "test").start(execution, version, NOW)
    return execution


def event(session, execution, node="experiment", kind="node.collecting", body=None):
    command = command_for(session, execution.id, node)
    return MessageEnvelope.model_validate_json(command.model_copy(update={
        "message_id": f"{command.command_id}:{kind}", "message_type": kind,
        "occurred_at": NOW.replace(tzinfo=UTC), "expires_at": None,
        "payload": event_payload(command, kind, body or {}),
    }).model_dump_json())


def outputs(execution, node="experiment"):
    return {"package" if node == "experiment" else "result": {"run_id": execution.id, "metadata": {"simulated": True}}}


def test_collection_completion_is_only_terminal_and_releases_exactly_one_parser(session):
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    command = command_for(session, execution.id, "experiment")
    assert command.payload["completion_policy"] == "collection"
    for kind, status in [("node.accepted", "accepted"), ("node.started", "running"), ("node.collecting", "collecting")]:
        assert engine.apply_event(event(session, execution, kind=kind), NOW) == EventDisposition.APPLIED
        assert node_run(session, execution.id, "experiment").status == status
        assert node_run(session, execution.id, "parse").status == "waiting_dependencies"
        assert len(outboxes(session)) == 1
    completed = event(session, execution, kind="node.completed", body={"outputs": outputs(execution)})
    assert completed.payload["business_event"] == "data.collect.completed"
    early = completed.model_copy(update={"payload": {**completed.payload, "business_event": "experiment.completed"}})
    assert engine.apply_event(early, NOW) == EventDisposition.QUARANTINED
    assert engine.apply_event(completed, NOW) == EventDisposition.APPLIED
    assert engine.apply_event(completed, NOW) == EventDisposition.IGNORED_STALE
    assert len(outboxes(session)) == 2
    assert command_for(session, execution.id, "parse").payload["operation"] == "data.parse"


def test_collecting_first_has_bounded_deadline_and_cannot_be_downgraded(session):
    from app.workflows.projection import workflow_runtime_read
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    assert engine.apply_event(event(session, execution), NOW + timedelta(seconds=10)) == EventDisposition.APPLIED
    command = command_for(session, execution.id, "experiment")
    attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.command_id == command.command_id))
    assert attempt.started_at is None
    assert attempt.execution_deadline_at == NOW + timedelta(seconds=3600)
    assert engine.apply_event(event(session, execution, kind="node.accepted"), NOW + timedelta(seconds=20)) == EventDisposition.IGNORED_STALE
    assert engine.apply_event(event(session, execution, kind="node.started"), NOW + timedelta(seconds=20)) == EventDisposition.APPLIED
    assert node_run(session, execution.id, "experiment").status == "collecting"
    again = event(session, execution).model_copy(update={"occurred_at": (NOW + timedelta(seconds=30)).replace(tzinfo=UTC)})
    engine.apply_event(again, NOW + timedelta(seconds=30))
    assert attempt.execution_deadline_at == NOW + timedelta(seconds=3600)
    state = next(item for item in workflow_runtime_read(session, execution.id)["nodes"] if item["node_id"] == "experiment")
    assert state["business_event"] == "data.collect.started"
    assert state["started_at"] == NOW
    assert engine.expire(NOW + timedelta(seconds=3600)) == 1
    assert node_run(session, execution.id, "experiment").status == "needs_attention"
    assert len(outboxes(session)) == 1


@pytest.mark.parametrize("field,value", [("gateway_id", "foreign"), ("attempt", 2), ("node_id", "parse")])
def test_wrong_collection_owner_cannot_update_state(session, field, value):
    execution = start(session)
    bad = event(session, execution).model_copy(update={field: value})
    assert WorkflowEngine(session, "test").apply_event(bad, NOW) == EventDisposition.QUARANTINED
    assert node_run(session, execution.id, "experiment").status == "queued"


def test_foreign_result_scope_and_forged_completion_strategy_are_quarantined(session):
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    bad = event(session, execution, kind="node.completed", body={"outputs": {"package": {"run_id": "foreign"}}})
    assert engine.apply_event(bad, NOW) == EventDisposition.QUARANTINED
    completed = event(session, execution, kind="node.completed", body={"outputs": outputs(execution)})
    forged = completed.model_copy(update={"payload": {**completed.payload, "completion_policy": "execution"}})
    assert engine.apply_event(forged, NOW) == EventDisposition.QUARANTINED
    assert node_run(session, execution.id, "parse").status == "waiting_dependencies"


def test_collection_completion_can_arrive_without_intermediate_events(session):
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    engine.apply_event(event(session, execution, kind="node.completed", body={"outputs": outputs(execution)}), NOW)
    assert node_run(session, execution.id, "parse").status == "queued"
    finished = event(session, execution, "parse", "node.completed", {"outputs": outputs(execution, "parse")})
    assert engine.apply_event(finished, NOW) == EventDisposition.APPLIED
    assert engine.apply_event(event(session, execution, "parse", "node.started"), NOW) == EventDisposition.IGNORED_STALE


def test_collecting_node_is_cancelable_with_immutable_policy(session):
    from app.workflows.api import OperationRequest
    from app.workflows.operations import OperationService
    execution = start(session)
    WorkflowEngine(session, "test").apply_event(event(session, execution), NOW)
    OperationService(session, "test").apply(node_run(session, execution.id, "experiment").id,
        OperationRequest(action="cancel", attempt=1, request_id="cancel-collecting", actor="tester", reason="test"), NOW)
    cancel = json.loads(outboxes(session)[-1].envelope_json)
    assert cancel["payload"]["completion_policy"] == "collection"
    assert cancel["message_type"] == "command.cancel"


def test_executor_collecting_outbox_is_durable_idempotent_and_fenced(session):
    from app.workflows.executors import ExecutorService
    execution = start(session)
    command = command_for(session, execution.id, "experiment")
    service = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix="test")
    job = service.accept(command, "ellipsometer-01", NOW)
    claimed = service.claim("ellipsometer-01", NOW)
    with pytest.raises(ConflictError):
        service.mark_collecting(job.id, NOW, lease_owner="foreign")
    service.mark_collecting(job.id, NOW, lease_owner=claimed.lease_owner)
    service.mark_collecting(job.id, NOW, lease_owner=claimed.lease_owner)
    rows = list(session.scalars(select(MessageOutbox).where(MessageOutbox.message_id.like("%node.collecting%"))))
    assert len(rows) == 1
    assert json.loads(rows[0].envelope_json)["payload"]["business_event"] == "data.collect.started"


def test_delayed_actual_start_tightens_deadline_without_regressing_collecting(session):
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    collecting = event(session, execution).model_copy(update={"occurred_at": (NOW + timedelta(seconds=3500)).replace(tzinfo=UTC)})
    engine.apply_event(collecting, NOW + timedelta(seconds=3500))
    command = command_for(session, execution.id, "experiment")
    attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.command_id == command.command_id))
    assert attempt.execution_deadline_at == NOW + timedelta(seconds=7100)
    actual_start = event(session, execution, kind="node.started")
    assert engine.apply_event(actual_start, NOW + timedelta(seconds=3510)) == EventDisposition.APPLIED
    assert attempt.started_at == NOW
    assert attempt.execution_deadline_at == NOW + timedelta(seconds=3600)
    assert node_run(session, execution.id, "experiment").status == "collecting"
    assert engine.expire(NOW + timedelta(seconds=3601)) == 1


def test_unmarked_command_cannot_enter_collection_lifecycle(session):
    from workflow_fixtures import material_graph
    execution, version = make_execution(session, material_graph())
    engine = WorkflowEngine(session, "test")
    engine.start(execution, version, NOW)
    command = command_for(session, execution.id, "magnetron_sputtering")
    collecting = command.model_copy(update={"message_id": "wrong-contract", "message_type": "node.collecting", "expires_at": None, "payload": {}})
    assert engine.apply_event(collecting, NOW) == EventDisposition.QUARANTINED
    assert node_run(session, execution.id, "magnetron_sputtering").status == "queued"


@pytest.mark.parametrize("field,value", [("operation", ["experiment.execute"]), ("node_type", {"type": "instrument_task"})])
def test_malformed_collection_descriptor_is_quarantined_not_poisoned(session, field, value):
    from app.workflows.executors import ExecutorService
    execution = start(session)
    command = command_for(session, execution.id, "experiment")
    command = command.model_copy(update={"payload": {**command.payload, field: value}})
    service = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix="test")
    assert service.ingest(command.model_dump_json().encode(), "ellipsometer-01", "test", NOW) == "quarantined"
    assert node_run(session, execution.id, "experiment").status == "queued"
