import json

import pytest
from sqlalchemy import select

from app.config import KafkaSettings, Settings
from app.database import Database
from app.workflows.engine import WorkflowEngine
from app.workflows.executors import ExecutorService
from app.workflows.models import ExecutorJob, MessageOutbox
from app.workflows.schemas import MessageEnvelope
from test_business_scheduling import business_graph
from workflow_fixtures import NOW, make_execution, command_for, node_run


@pytest.fixture
def session(tmp_path):
    db = Database(f"sqlite:///{tmp_path / 'executors-business.db'}")
    db.create_schema()
    with db.session_factory() as session:
        yield session
    db.dispose()


def start(session):
    execution, version = make_execution(session, business_graph())
    WorkflowEngine(session, "test").start(execution, version, NOW)
    return execution


@pytest.mark.parametrize("role,gateway", [("parser", "parser-01"), ("simulator", "device-01")])
def test_v2_consumer_subscribes_only_its_executor_topic(monkeypatch, role, gateway):
    import confluent_kafka
    from app.workflows.kafka import create_command_consumer
    captured = {}
    class Consumer:
        def __init__(self, config): captured["config"] = config
        def subscribe(self, topics): captured["topics"] = topics
    monkeypatch.setattr(confluent_kafka, "Consumer", Consumer)
    create_command_consumer(KafkaSettings(topic_prefix="test"), role, gateway, messaging_version=2)
    assert captured["topics"] == [f"test.commands.{gateway}"]


def test_foreign_source_cannot_accept_or_execute_job(session):
    execution = start(session)
    command = command_for(session, execution.id, "experiment")
    service = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix="test",
                              source_topic="test.commands.device-02", messaging_version=2)
    assert service.ingest(command.model_dump_json().encode(), "device-01", "test", NOW) == "quarantined"
    assert list(session.scalars(select(ExecutorJob))) == []


def test_collect_simulation_and_business_event_chain(session):
    from app.workflows.adapters import AdapterRegistry, ExecutionContext
    execution = start(session)
    engine = WorkflowEngine(session, "test")
    adapters = AdapterRegistry(Settings(manage_db_base_url=None), simulator_enabled=True)
    for node_id, role, gateway in [("experiment", "simulator", "device-01"),
                                  ("collect", "simulator", "collector-01"), ("parse", "parser", "parser-01")]:
        command = command_for(session, execution.id, node_id)
        service = ExecutorService(session, role=role, simulator_enabled=True, topic_prefix="test")
        job = service.accept(command, gateway, NOW)
        accepted = MessageEnvelope.model_validate_json(session.scalar(select(MessageOutbox).where(
            MessageOutbox.message_id.like(f"executor:{command.command_id}:node.accepted:%"))).envelope_json)
        assert accepted.payload["business_event"].endswith(".accepted")
        assert engine.apply_event(accepted, NOW).value == "applied"
        assert node_run(session, execution.id, node_id).status == "accepted"
        claimed = service.claim(gateway, NOW)
        started = MessageEnvelope.model_validate_json(session.scalar(select(MessageOutbox).where(
            MessageOutbox.message_id.like(f"executor:{command.command_id}:node.started:%"))).envelope_json)
        assert engine.apply_event(started, NOW).value == "applied"
        outputs = adapters.execute(command, ExecutionContext.from_command(command))
        if node_id == "collect":
            assert outputs["package"]["metadata"]["simulated"] is True
            assert outputs["package"]["run_id"] == execution.id
        service.finish(job.id, outputs, NOW, lease_owner=claimed.lease_owner)
        completed = MessageEnvelope.model_validate_json(session.scalar(select(MessageOutbox).where(
            MessageOutbox.message_id.like(f"executor:{command.command_id}:node.completed:%"))).envelope_json)
        assert engine.apply_event(completed, NOW).value == "applied"
    assert node_run(session, execution.id, "parse").status == "completed"


def test_v2_cancel_before_execute_durable_tombstone(session):
    execution = start(session)
    execute = command_for(session, execution.id, "experiment")
    cancel = execute.model_copy(update={"message_id": "cancel-first", "message_type": "command.cancel",
        "payload": {"messaging_version": 2, "operation": "experiment.execute",
                    "reason": "test", "require_cancellation_tombstone": True}})
    service = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix="test")
    job = service.accept(cancel, "device-01", NOW)
    assert service.accept(execute, "device-01", NOW).id == job.id
    assert service.claim("device-01", NOW) is None
    row = session.scalar(select(MessageOutbox).where(MessageOutbox.message_id.like(f"executor:{execute.command_id}:node.cancelled:%")))
    assert json.loads(row.envelope_json)["payload"]["business_event"] == "experiment.cancelled"


def test_foreign_route_does_not_poison_valid_command_redelivery(session):
    execution = start(session)
    command = command_for(session, execution.id, "experiment")
    raw = command.model_dump_json().encode()
    wrong = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix="test",
                            source_topic="test.commands.device-02", messaging_version=2)
    assert wrong.ingest(raw, "device-01", "test", NOW) == "quarantined"
    valid = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix="test",
                            source_topic="test.commands.device-01", messaging_version=2)
    assert valid.ingest(raw, "device-01", "test", NOW) == "applied"
    assert valid.ingest(raw, "device-01", "test", NOW) == "duplicate"
    assert len(list(session.scalars(select(ExecutorJob)))) == 1


def test_wrong_operation_cancel_cannot_cancel_job(session):
    execution = start(session)
    command = command_for(session, execution.id, "experiment")
    service = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix="test")
    job = service.accept(command, "device-01", NOW)
    cancel = command.model_copy(update={"message_id": "wrong-operation-cancel", "message_type": "command.cancel",
        "payload": {"messaging_version": 2, "operation": "data.collect", "reason": "test", "require_cancellation_tombstone": True}})
    assert service.ingest(cancel.model_dump_json().encode(), "device-01", "test", NOW) == "quarantined"
    assert job.status == "accepted"
    assert job.lease_owner is None
