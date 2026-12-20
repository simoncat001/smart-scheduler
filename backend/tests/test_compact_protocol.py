from datetime import UTC, datetime, timedelta
import importlib
import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from app.database import Database
from app.models import Execution
from app.workflows.ellipsometer_test import EllipsometerTestService
from app.workflows.messaging import EventConsumer, MessagingService, OutboxPublisher
from app.workflows.models import MessageInbox, NodeAttempt, WorkflowRun
from app.workflows.schemas import EventDisposition
from app.workflows.topics import validated_outbox_topic
from test_ellipsometer_test_flow import outputs
from test_kafka_messaging import BrokerMessage, ConsumerDouble, TransportDouble
from workflow_fixtures import command_for, node_run, outboxes


NOW = datetime(2026, 10, 14, 0, 0)
COMMAND_FIELDS = {"version", "type", "command_id", "run_id", "gateway_id", "node_id", "operation", "expires_at", "params"}


@pytest.fixture
def database(tmp_path):
    db = Database(f"sqlite:///{tmp_path / 'compact.db'}")
    db.create_schema()
    yield db
    db.dispose()


def start(database, *, legacy=False, legacy_compact=False):
    with database.session_factory.begin() as session:
        result = EllipsometerTestService(session, "test").start(
            str(uuid4()), "ellipsometer-01", "ellipsometer-parser-01", NOW)
        command = command_for(session, result["run_id"], "experiment")
        if legacy or legacy_compact:
            execution = session.get(Execution, command.run_id)
            context = json.loads(execution.dispatch_payload)
            if legacy_compact:
                context["wire_protocol"] = "compact-v1"
            else:
                context.pop("wire_protocol", None)
            execution.dispatch_payload = json.dumps(context)
            payload = dict(command.payload)
            if legacy_compact:
                payload["wire_protocol"] = "compact-v1"
            else:
                payload.pop("wire_protocol", None)
            payload["execution_context"] = context
            command = command.model_copy(update={"payload": payload})
            attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.command_id == command.command_id))
            attempt.command_json = command.model_dump_json()
            outboxes(session)[0].envelope_json = command.model_dump_json()
        return command


def event(command, status, **body):
    return {"version": 1, "event_id": f"{command.command_id}:{status}",
            "command_id": command.command_id, "gateway_id": command.gateway_id,
            "node_id": command.node_id,
            "status": status, "occurred_at": NOW.replace(tzinfo=UTC).isoformat(), **body}


def ingest(database, body):
    with database.session_factory.begin() as session:
        return MessagingService(session, "test").ingest(json.dumps(body).encode(), "mock-executor", NOW)


def publish(database, transport=None, *, now=NOW):
    transport = transport or TransportDouble()
    sent = OutboxPublisher(database.session_factory, transport, topic_prefix="test", clock=lambda: now).publish_batch(now)
    return sent, transport


def test_actual_publisher_emits_compact_command_with_business_parameters(database):
    command = start(database)
    sent, transport = publish(database)
    assert sent == 1
    topic, key, raw = transport.sent[0]
    message = json.loads(raw)
    assert set(message) == COMMAND_FIELDS
    assert message["version"] == 1 and message["type"] == "execute"
    assert message["command_id"] == command.command_id
    assert message["node_id"] == "experiment"
    assert topic == "test.commands.ellipsometer-01" and key == command.node_run_id
    assert message["params"] == {
        "instrument_code": "ellipsometer",
        "sample_id": command.payload["execution_context"]["sample_id"],
        "experiment_batch_id": command.payload["execution_context"]["experiment_batch_id"],
    }
    with database.session_factory() as session:
        validated_outbox_topic(session, topic, raw.decode(), "test")
        assert "input_ports" in command_for(session, command.run_id, "experiment").payload


def test_compact_chain_releases_parser_only_after_collection_completion(database):
    command = start(database)
    for status, expected in (("accepted", "accepted"), ("started", "running"), ("collecting", "collecting")):
        assert ingest(database, event(command, status)) == EventDisposition.APPLIED
        with database.session_factory() as session:
            assert node_run(session, command.run_id, "experiment").status == expected
            assert node_run(session, command.run_id, "parse").status == "waiting_dependencies"
            assert len(outboxes(session)) == 1
    completed = event(command, "completed", outputs=outputs(command))
    assert ingest(database, completed) == EventDisposition.APPLIED
    assert ingest(database, completed) == EventDisposition.DUPLICATE
    with database.session_factory() as session:
        parser = command_for(session, command.run_id, "parse")
    sent, transport = publish(database)
    assert sent == 1
    body = json.loads(transport.sent[0][2])
    assert body["operation"] == "data.parse" and body["gateway_id"] == "ellipsometer-parser-01"
    assert body["node_id"] == "parse"
    assert body["params"]["package"] == outputs(command)["package"]
    assert set(body) == COMMAND_FIELDS
    assert ingest(database, event(parser, "completed", outputs=outputs(parser))) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert session.get(WorkflowRun, command.run_id).status == "completed"
        assert len(outboxes(session)) == 2


@pytest.mark.parametrize("updates", [
    {"version": True}, {"version": "1"}, {"version": 2},
    {"gateway_id": "another-executor"}, {"command_id": "00000000-0000-4000-8000-000000000099"},
    {"node_id": "parse"}, {"node_id": ""}, {"node_id": None}, {"node_id": 1},
    {"occurred_at": "2026-10-14T00:00:00"}, {"status": "unknown"},
    {"operation": "data.parse"}, {"outputs": {}},
    {"event_id": ""}, {"status": "completed"}, {"status": "failed"},
])
def test_invalid_compact_status_is_quarantined_without_advancing(database, updates):
    command = start(database)
    raw = {**event(command, "accepted"), **updates}
    assert ingest(database, raw) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "experiment").status == "queued"
        assert len([row for row in outboxes(session) if row.topic == "test.dlq"]) == 1


def test_event_id_conflict_does_not_overwrite_completed_outputs(database):
    command = start(database)
    completed = event(command, "completed", outputs=outputs(command))
    assert ingest(database, completed) == EventDisposition.APPLIED
    changed = json.loads(json.dumps(completed))
    changed["outputs"]["package"]["artifact_ref"]["artifact_id"] = "different-artifact"
    assert ingest(database, changed) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert json.loads(node_run(session, command.run_id, "experiment").outputs_json)["package"]["artifact_ref"]["artifact_id"] == "simulated-ellipsometer-package"
        assert len([row for row in outboxes(session) if row.topic == "test.commands.ellipsometer-parser-01"]) == 1


@pytest.mark.parametrize("field, value", [("run_id", str(uuid4())), ("sample_id", "another-sample"),
                                          ("experiment_batch_id", "another-batch")])
def test_foreign_collected_data_cannot_release_parser(database, field, value):
    command = start(database)
    result = outputs(command)
    result["package"][field] = value
    assert ingest(database, event(command, "completed", outputs=result)) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "parse").status == "waiting_dependencies"


def test_parser_result_requires_the_original_source_artifact(database):
    command = start(database)
    assert ingest(database, event(command, "completed", outputs=outputs(command))) == EventDisposition.APPLIED
    with database.session_factory() as session:
        parser = command_for(session, command.run_id, "parse")
    result = outputs(parser)
    result["result"]["source_artifact_id"] = "another-artifact"
    assert ingest(database, event(parser, "completed", outputs=result)) == EventDisposition.QUARANTINED


def test_late_intermediate_status_does_not_regress_collecting(database):
    command = start(database)
    assert ingest(database, event(command, "collecting")) == EventDisposition.APPLIED
    assert ingest(database, event(command, "accepted")) == EventDisposition.IGNORED_STALE
    assert ingest(database, event(command, "started")) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "experiment").status == "collecting"


@pytest.mark.parametrize("status", ["failed", "needs_attention"])
def test_error_status_preserves_failure_or_uncertainty(database, status):
    command = start(database)
    assert ingest(database, event(command, status, error="device status uncertain")) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "experiment").status == status
        assert node_run(session, command.run_id, "parse").status in {"waiting_dependencies", "skipped"}
        assert len(outboxes(session)) == 1


def test_cancel_uses_original_command_and_compact_format(database):
    from app.workflows.api import OperationRequest
    from app.workflows.operations import OperationService

    command = start(database)
    with database.session_factory.begin() as session:
        OperationService(session, "test").apply(command.node_run_id, OperationRequest(
            request_id="compact-stop", action="cancel", attempt=1, actor="tester", reason="operator stop"), NOW)
    sent, transport = publish(database)
    assert sent == 1
    topic, _, raw = transport.sent[0]
    cancel = json.loads(raw)
    assert cancel == {
        "version": 1, "type": "cancel", "command_id": command.command_id,
        "run_id": command.run_id, "gateway_id": command.gateway_id, "node_id": "experiment",
        "operation": "experiment.execute", "expires_at": "2026-10-14T00:02:00Z", "reason": "operator stop",
    }
    with database.session_factory() as session:
        validated_outbox_topic(session, topic, raw.decode(), "test")
    assert ingest(database, event(command, "cancelled")) == EventDisposition.APPLIED


def test_node_identity_distinguishes_nodes_sharing_one_executor(database):
    with database.session_factory.begin() as session:
        result = EllipsometerTestService(session, "test").start(
            "shared-executor", "shared-01", "shared-01", NOW)
        experiment = command_for(session, result["run_id"], "experiment")
    assert ingest(database, event(experiment, "completed", outputs=outputs(experiment))) == EventDisposition.APPLIED
    with database.session_factory() as session:
        parser = command_for(session, experiment.run_id, "parse")
        assert parser.gateway_id == experiment.gateway_id
    wrong = event(parser, "accepted", node_id="experiment")
    assert ingest(database, wrong) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert node_run(session, experiment.run_id, "experiment").status == "completed"
        assert node_run(session, experiment.run_id, "parse").status == "queued"
    assert ingest(database, event(parser, "accepted")) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert node_run(session, experiment.run_id, "experiment").status == "completed"
        assert node_run(session, experiment.run_id, "parse").status == "accepted"


def test_node_identity_legacy_status_and_explicit_status_deduplicate(database):
    command = start(database, legacy_compact=True)
    explicit = event(command, "accepted")
    legacy = {key: value for key, value in explicit.items() if key != "node_id"}
    assert ingest(database, legacy) == EventDisposition.APPLIED
    assert ingest(database, explicit) == EventDisposition.DUPLICATE
    with database.session_factory() as session:
        row = session.scalar(select(MessageInbox).where(MessageInbox.message_id == explicit["event_id"]))
        assert json.loads(row.envelope_json)["node_id"] == "experiment"


def test_node_identity_legacy_wire_command_remains_validated(database):
    codec = importlib.import_module("app.workflows.compact")
    command = start(database, legacy_compact=True)
    wire = codec.encode_command(command).model_dump(mode="json", exclude_none=True)
    assert "node_id" not in wire
    with database.session_factory() as session:
        decoded = codec.command_from_wire(session, json.dumps(wire), topic_prefix="test")
        assert decoded.node_id == "experiment" and decoded.command_id == command.command_id
        wire["node_id"] = "parse"
        with pytest.raises(ValueError):
            codec.command_from_wire(session, json.dumps(wire), topic_prefix="test")


def test_node_identity_new_status_requires_explicit_node(database):
    command = start(database)
    missing = event(command, "accepted")
    missing.pop("node_id")
    assert ingest(database, missing) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "experiment").status == "queued"


def test_node_identity_new_command_cannot_omit_node(database):
    codec = importlib.import_module("app.workflows.compact")
    command = start(database)
    wire = codec.encode_command(command).model_dump(mode="json", exclude_none=True)
    wire.pop("node_id")
    with database.session_factory() as session, pytest.raises(ValueError):
        codec.command_from_wire(session, json.dumps(wire), topic_prefix="test")


def test_node_identity_cancel_cannot_target_another_node(database):
    codec = importlib.import_module("app.workflows.compact")
    command = start(database)
    wire = codec.encode_command(command).model_dump(mode="json", exclude_none=True)
    wire.update(type="cancel", node_id="parse")
    wire.pop("params")
    with database.session_factory() as session, pytest.raises(ValueError):
        codec.command_from_wire(session, json.dumps(wire), topic_prefix="test")


def test_node_identity_legacy_flow_keeps_wire_shape_for_downstream_parser(database):
    experiment = start(database, legacy_compact=True)
    sent, transport = publish(database)
    assert sent == 1
    assert set(json.loads(transport.sent[0][2])) == COMMAND_FIELDS - {"node_id"}
    completed = event(experiment, "completed", outputs=outputs(experiment))
    completed.pop("node_id")
    assert ingest(database, completed) == EventDisposition.APPLIED
    sent, transport = publish(database)
    assert sent == 1
    parser_wire = json.loads(transport.sent[0][2])
    assert parser_wire["operation"] == "data.parse"
    assert set(parser_wire) == COMMAND_FIELDS - {"node_id"}
    with database.session_factory() as session:
        parser = command_for(session, experiment.run_id, "parse")
    completed = event(parser, "completed", outputs=outputs(parser))
    completed.pop("node_id")
    assert ingest(database, completed) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert session.get(WorkflowRun, experiment.run_id).status == "completed"


@pytest.mark.parametrize("marker", [[], {}])
def test_compact_invalid_protocol_marker_is_a_validation_error(database, marker):
    codec = importlib.import_module("app.workflows.compact")
    command = start(database)
    malformed = command.model_copy(update={"payload": {**command.payload, "wire_protocol": marker}})
    with pytest.raises(ValueError):
        codec.encode_command(malformed)


def test_retry_after_broker_ack_republishes_identical_compact_bytes(database):
    start(database)
    transport = TransportDouble()
    sender = OutboxPublisher(database.session_factory, transport, topic_prefix="test", clock=lambda: NOW)
    original = sender._finish

    def fail_commit(*args):
        raise SQLAlchemyError("database unavailable after broker ack")

    sender._finish = fail_commit
    with pytest.raises(SQLAlchemyError):
        sender.publish_batch(NOW)
    sender._finish = original
    assert sender.publish_batch(NOW + timedelta(seconds=61)) == 1
    assert transport.sent[0][2] == transport.sent[1][2]
    assert json.loads(transport.sent[0][2])["type"] == "execute"


def test_expired_compact_command_is_not_published(database):
    start(database)
    sent, transport = publish(database, now=NOW + timedelta(hours=1))
    assert sent == 0 and transport.sent == []
    with database.session_factory() as session:
        assert outboxes(session)[0].status == "expired"


def test_old_running_workflow_keeps_original_format_for_later_parser(database):
    from app.workflows.protocol import event_payload

    command = start(database, legacy=True)
    completed = command.model_copy(update={"message_type": "node.completed", "message_id": "old-completed",
        "expires_at": None, "payload": event_payload(command, "node.completed", {"outputs": outputs(command)})})
    with database.session_factory.begin() as session:
        assert MessagingService(session, "test").ingest(completed.model_dump_json().encode(), "mock", NOW) == EventDisposition.APPLIED
    _, transport = publish(database)
    parser = json.loads(transport.sent[0][2])
    assert parser["message_type"] == "command.execute" and "version" not in parser
    assert "input_ports" in parser["payload"]


def test_compact_event_cannot_reinterpret_an_old_attempt(database):
    command = start(database, legacy=True)
    assert ingest(database, event(command, "accepted")) == EventDisposition.QUARANTINED


def test_compact_event_cannot_update_a_command_from_another_namespace(database):
    with database.session_factory.begin() as session:
        result = EllipsometerTestService(session, "other").start(
            "other-run", "ellipsometer-01", "ellipsometer-parser-01", NOW)
        command = command_for(session, result["run_id"], "experiment")
    assert ingest(database, event(command, "accepted")) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "experiment").status == "queued"


def test_offset_retry_uses_persisted_compact_event_without_duplicate_parser(database):
    command = start(database)
    message = BrokerMessage(json.dumps(event(command, "completed", outputs=outputs(command))).encode())
    message.topic = lambda: "test.events"
    consumer = ConsumerDouble([message])
    consumer.commit_error = True
    receiver = EventConsumer(database.session_factory, consumer, topic_prefix="test", clock=lambda: NOW)
    with pytest.raises(RuntimeError):
        receiver.process_one()
    consumer.commit_error = False
    assert receiver.process_one()
    assert consumer.polls == 1
    with database.session_factory() as session:
        assert len([row for row in outboxes(session) if row.topic == "test.commands.ellipsometer-parser-01"]) == 1
        assert len(list(session.scalars(select(MessageInbox).where(MessageInbox.handler == "engine")))) == 1


def test_compact_message_from_wrong_actual_topic_is_quarantined(database):
    command = start(database)
    message = BrokerMessage(json.dumps(event(command, "completed", outputs=outputs(command))).encode())
    message.topic = lambda: "another.events"
    receiver = EventConsumer(database.session_factory, ConsumerDouble([message]), topic_prefix="test", clock=lambda: NOW)
    assert receiver.process_one()
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "experiment").status == "queued"


def test_deeply_nested_poison_json_does_not_block_following_events(database):
    command = start(database)
    poison = BrokerMessage(b"[" * 10000 + b"0" + b"]" * 10000)
    accepted = BrokerMessage(json.dumps(event(command, "accepted")).encode(), 1)
    poison.topic = accepted.topic = lambda: "test.events"
    consumer = ConsumerDouble([poison, accepted])
    receiver = EventConsumer(database.session_factory, consumer, topic_prefix="test", clock=lambda: NOW)
    assert receiver.process_one()
    assert receiver.process_one()
    assert consumer.committed == [0, 1]
    with database.session_factory() as session:
        assert node_run(session, command.run_id, "experiment").status == "accepted"
        assert len([row for row in outboxes(session) if row.topic == "test.dlq"]) == 1


def test_route_guard_rejects_compact_parameter_changes(database):
    start(database)
    _, transport = publish(database)
    topic, _, raw = transport.sent[0]
    changed = json.loads(raw)
    changed["params"]["sample_id"] = "different-sample"
    with database.session_factory() as session, pytest.raises(ValueError):
        validated_outbox_topic(session, topic, json.dumps(changed), "test")


def test_example_compact_shapes_are_accepted_by_production_models():
    codec = importlib.import_module("app.workflows.compact")
    path = Path(__file__).resolve().parents[2] / "docs/examples/compact-executor-messages.json"
    examples = json.loads(path.read_text())
    for role in ("experiment", "parser"):
        codec.CompactCommand.model_validate_json(json.dumps(examples[role]["command"]))
        for raw in examples[role]["events"]:
            codec.CompactEvent.model_validate_json(json.dumps(raw))
    codec.CompactCommand.model_validate_json(json.dumps(examples["cancel_command"]))
