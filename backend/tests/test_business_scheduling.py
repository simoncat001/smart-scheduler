from datetime import timedelta
import json

import pytest
from sqlalchemy import select

from app.database import Database
from app.workflows.engine import WorkflowEngine
from app.workflows.models import NodeAttempt
from app.workflows.schemas import WorkflowGraph, EventDisposition
from app.workflows.protocol import event_payload
from app.workflows.run_context import read_run_context
from workflow_fixtures import NOW, command_for, event_for, make_execution, node_run, outboxes


def business_graph(device="device-01", collector="collector-01", parser="parser-01"):
    port = {"schema": {"type": "object", "minProperties": 1}}
    def binding(kind, gateway, adapter):
        return {"kind": kind, "gateway_id": gateway, "adapter_id": adapter}
    return WorkflowGraph.model_validate({"messaging_version": 2, "nodes": [
        {"id": "experiment", "type": "instrument_task", "label": "实验", "config": {"instrument_code": "xrd"},
         "executor": binding("device", device, "simulator"), "outputs": {"result": port}},
        {"id": "collect", "type": "data_collect", "label": "采集",
         "config": {"instrument_code": "xrd", "source_kind": "artifact", "source_id": "xrd-store"},
         "executor": binding("device", collector, "simulator"), "inputs": {"experiment": port}, "outputs": {"package": port}},
        {"id": "parse", "type": "data_parse", "label": "解析", "config": {"parser_id": "manage_db"},
         "executor": binding("compute", parser, "manage_db"), "inputs": {"package": port}, "outputs": {"result": port}},
    ], "edges": [
        {"source": "experiment", "target": "collect", "source_port": "result", "target_port": "experiment"},
        {"source": "collect", "target": "parse", "source_port": "package", "target_port": "package"},
    ]})


@pytest.fixture
def session(tmp_path):
    db = Database(f"sqlite:///{tmp_path / 'business.db'}")
    db.create_schema()
    with db.session_factory() as session:
        yield session
    db.dispose()


def start(session, graph=None):
    execution, version = make_execution(session, graph or business_graph())
    WorkflowEngine(session, "test").start(execution, version, NOW)
    return execution


def result(session, execution, node, kind="node.completed", outputs=None):
    event = event_for(session, execution.id, node, outputs, kind)
    return event.model_copy(update={"payload": event_payload(command_for(session, execution.id, node), kind, event.payload)})


def complete(session, execution, node, outputs):
    assert WorkflowEngine(session, "test").apply_event(result(session, execution, node, outputs=outputs), NOW) == EventDisposition.APPLIED


def collection_package(session, execution, node_id="collect"):
    command = command_for(session, execution.id, node_id)
    return {"run_id": execution.id, "sample_id": command.payload["execution_context"].get("sample_id"),
            "experiment_batch_id": command.payload["execution_context"].get("experiment_batch_id"),
            "instrument_code": "xrd", "metadata": {"source_kind": "artifact", "source_id": "xrd-store"},
            "standard_data_ref": {"artifact_id": "sample-artifact"}, "scheduler_observation": {"xrd_phase": "bcc"}}


def test_three_stage_routing_and_acceptance_start_are_distinct(session):
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    cmd = command_for(session, execution.id, "experiment")
    assert cmd.payload["operation"] == "experiment.execute"
    assert outboxes(session)[0].topic == "test.commands.device-01"
    accepted = result(session, execution, "experiment", "node.accepted")
    assert engine.apply_event(accepted, NOW) == EventDisposition.APPLIED
    attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.command_id == cmd.command_id))
    assert attempt.started_at is None
    assert attempt.execution_deadline_at is None
    assert len(outboxes(session)) == 1
    started = result(session, execution, "experiment", "node.started")
    assert engine.apply_event(started, NOW + timedelta(seconds=20)) == EventDisposition.APPLIED
    assert attempt.started_at == NOW
    assert len(outboxes(session)) == 1
    complete(session, execution, "experiment", {"result": {"xrd_phase": "bcc"}})
    collect = command_for(session, execution.id, "collect")
    assert collect.payload["operation"] == "data.collect"
    assert {row.topic for row in outboxes(session)} == {"test.commands.device-01", "test.commands.collector-01"}
    complete(session, execution, "collect", {"package": collection_package(session, execution)})
    assert outboxes(session)[-1].topic == "test.commands.parser-01"
    assert command_for(session, execution.id, "parse").payload["operation"] == "data.parse"
    complete(session, execution, "parse", {"result": {"xrd_phase": "bcc"}})
    context = read_run_context(session, execution.id)
    assert context["status"] == "completed"
    assert context["package_count"] == 2
    packets = {p["node_id"]: p for p in context["packages"]}
    assert packets["parse"]["source_artifact_id"] == packets["collect"]["id"] == "sample-artifact"


@pytest.mark.parametrize("field,value", [("operation", "data.collect"), ("messaging_version", 1),
                                        ("business_event", "experiment.started")])
def test_wrong_business_metadata_quarantined_without_advancing(session, field, value):
    execution = start(session)
    event = result(session, execution, "experiment", outputs={"result": {"x": 1}})
    bad = event.model_copy(update={"payload": {**event.payload, field: value}})
    assert WorkflowEngine(session, "test").apply_event(bad, NOW) == EventDisposition.QUARANTINED
    assert node_run(session, execution.id, "experiment").status == "queued"
    assert len(outboxes(session)) == 1


def test_missing_metadata_rejected_and_completion_without_start_allowed(session):
    execution = start(session)
    legacy = event_for(session, execution.id, "experiment", {"result": {"x": 1}})
    engine = WorkflowEngine(session, "test")
    assert engine.apply_event(legacy, NOW) == EventDisposition.QUARANTINED
    completed = result(session, execution, "experiment", outputs={"result": {"x": 1}})
    assert engine.apply_event(completed, NOW) == EventDisposition.APPLIED
    assert engine.apply_event(completed, NOW) == EventDisposition.IGNORED_STALE
    assert len(outboxes(session)) == 2


def test_shared_executor_and_gateway_ownership(session):
    execution = start(session, business_graph(collector="device-01"))
    bad = result(session, execution, "experiment", "node.started").model_copy(update={"gateway_id": "device-02"})
    engine = WorkflowEngine(session, "test")
    assert engine.apply_event(bad, NOW) == EventDisposition.QUARANTINED
    complete(session, execution, "experiment", {"result": {"x": 1}})
    assert {row.topic for row in outboxes(session)} == {"test.commands.device-01"}


def test_topic_provisioning_uses_pinned_protocol_and_cancel_retains_operation(session):
    from app.workflows.topics import required_topics
    from app.workflows.api import OperationRequest
    from app.workflows.operations import OperationService
    execution = start(session)
    expected = {"test.commands.device-01", "test.commands.collector-01", "test.commands.parser-01"}
    assert expected <= required_topics(session, "test")
    OperationService(session, "test").apply(node_run(session, execution.id, "experiment").id,
        OperationRequest(action="cancel", attempt=1, request_id="business-cancel", actor="tester", reason="test"), NOW)
    cancel = json.loads(outboxes(session)[-1].envelope_json)
    assert cancel["payload"]["operation"] == "experiment.execute"
    assert cancel["payload"]["messaging_version"] == 2
    assert cancel["payload"]["require_cancellation_tombstone"] is True


def test_accepted_start_wait_is_bounded_without_automatic_retry(session):
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    accepted = result(session, execution, "experiment", "node.accepted")
    engine.apply_event(accepted, NOW)
    assert engine.expire(NOW + timedelta(seconds=119)) == 0
    assert engine.expire(NOW + timedelta(seconds=120)) == 1
    assert node_run(session, execution.id, "experiment").status == "needs_attention"
    assert len(outboxes(session)) == 1


def test_projection_has_actual_start_and_late_acceptance_cannot_regress(session):
    from datetime import UTC
    from app.workflows.projection import workflow_runtime_read
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    engine.apply_event(result(session, execution, "experiment", "node.accepted"), NOW)
    state = next(node for node in workflow_runtime_read(session, execution.id)["nodes"] if node["node_id"] == "experiment")
    assert state["started_at"] is None
    assert state["business_event"] == "experiment.accepted"
    actual = NOW + timedelta(seconds=10)
    started = result(session, execution, "experiment", "node.started").model_copy(update={"occurred_at": actual.replace(tzinfo=UTC)})
    assert engine.apply_event(started, NOW + timedelta(seconds=30)) == EventDisposition.APPLIED
    assert engine.apply_event(result(session, execution, "experiment", "node.accepted"), NOW + timedelta(seconds=40)) == EventDisposition.IGNORED_STALE
    state = next(node for node in workflow_runtime_read(session, execution.id)["nodes"] if node["node_id"] == "experiment")
    assert state["started_at"] == actual
    assert state["business_event"] == "experiment.started"
    assert state["operation"] == "experiment.execute"
    complete(session, execution, "experiment", {"result": {"x": 1}})
    assert engine.apply_event(started, NOW + timedelta(seconds=50)) == EventDisposition.IGNORED_STALE


@pytest.mark.parametrize("field,value", [("run_id", "00000000-0000-4000-8000-000000000999"),
    ("sample_id", "foreign"), ("experiment_batch_id", "foreign"), ("instrument_code", "eds"),
    ("metadata", {"source_kind": "artifact", "source_id": "foreign"}), ("standard_data_ref", {})])
def test_collection_result_ownership_is_checked_before_successor_dispatch(session, field, value):
    execution = start(session)
    complete(session, execution, "experiment", {"result": {"xrd_phase": "bcc"}})
    package = collection_package(session, execution)
    package[field] = value
    event = result(session, execution, "collect", outputs={"package": package})
    assert WorkflowEngine(session, "test").apply_event(event, NOW) == EventDisposition.QUARANTINED
    assert node_run(session, execution.id, "collect").status == "queued"
    assert node_run(session, execution.id, "parse").status == "waiting_dependencies"
    assert len(outboxes(session)) == 2


def test_existing_http_result_bridge_adds_pinned_v2_metadata(session):
    from app.workflows.results import ResultService
    execution = start(session)
    command = command_for(session, execution.id, "experiment")
    attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.command_id == command.command_id))
    service = ResultService(session, "test")
    actual = NOW + timedelta(seconds=10)
    assert service._apply(attempt, "http-business-start", {}, actual, kind="node.started") == EventDisposition.APPLIED
    assert attempt.started_at == actual
    assert service.ingest(attempt, "http-business-result", {"xrd_phase": "bcc"}, None, actual) == EventDisposition.APPLIED
    assert node_run(session, execution.id, "collect").status == "queued"


def test_two_executor_chains_complete_in_reverse_order_without_crossing_ownership(session):
    raw = business_graph().model_dump(mode="json", by_alias=True)
    raw["nodes"] += [{**node, "id": node["id"] + "-2", "executor": {
        **node["executor"], "gateway_id": node["executor"]["gateway_id"] + "-2"}} for node in raw["nodes"]]
    raw["edges"] += [{**edge, "source": edge["source"] + "-2", "target": edge["target"] + "-2"} for edge in raw["edges"]]
    execution = start(session, WorkflowGraph.model_validate(raw))
    assert {row.topic for row in outboxes(session)} == {"test.commands.device-01", "test.commands.device-01-2"}
    complete(session, execution, "experiment-2", {"result": {"xrd_phase": "bcc"}})
    assert node_run(session, execution.id, "experiment").status == "queued"
    assert node_run(session, execution.id, "collect").status == "waiting_dependencies"
    complete(session, execution, "collect-2", {"package": collection_package(session, execution, "collect-2")})
    complete(session, execution, "parse-2", {"result": {"xrd_phase": "bcc"}})
    complete(session, execution, "experiment", {"result": {"xrd_phase": "fcc"}})
    wrong = result(session, execution, "collect", outputs={"package": collection_package(session, execution)})
    wrong = wrong.model_copy(update={"attempt": 2})
    assert WorkflowEngine(session, "test").apply_event(wrong, NOW) == EventDisposition.QUARANTINED
    complete(session, execution, "collect", {"package": collection_package(session, execution)})
    complete(session, execution, "parse", {"result": {"xrd_phase": "fcc"}})
    assert len(outboxes(session)) == 6
    assert len({row.message_id for row in outboxes(session)}) == 6
