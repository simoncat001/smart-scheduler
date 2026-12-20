from datetime import UTC, timedelta
from uuid import uuid4

import pytest

from app.workflows.schemas import WorkflowGraph, MessageEnvelope
from app.workflows.definitions import validate_graph
from workflow_fixtures import NOW, material_graph


def protocol():
    from app.workflows import protocol
    return protocol


def command(node_type="instrument_task", version=2):
    return MessageEnvelope(
        message_id=str(uuid4()), message_type="command.execute", run_id=str(uuid4()),
        workflow_version_id=str(uuid4()), node_id="experiment", node_run_id=str(uuid4()),
        attempt=1, command_id=str(uuid4()), gateway_id="device-01", adapter_id="simulator",
        occurred_at=NOW.replace(tzinfo=UTC), expires_at=(NOW + timedelta(minutes=5)).replace(tzinfo=UTC),
        payload={"node_type": node_type, **protocol().command_metadata(node_type, version)},
    )


def test_graph_protocol_default_and_collector_validation():
    graph = material_graph()
    assert graph.messaging_version == 1
    raw = graph.model_dump(mode="json", by_alias=True)
    raw["nodes"][1]["type"] = "data_collect"
    raw["nodes"][1]["config"] = {"instrument_code": "xrd", "source_kind": "artifact", "source_id": "xrd-store"}
    with pytest.raises(ValueError, match="messaging_version"):
        validate_graph(WorkflowGraph.model_validate(raw))
    raw["messaging_version"] = 2
    validate_graph(WorkflowGraph.model_validate(raw))
    assert WorkflowGraph.model_validate(raw).messaging_version == 2


@pytest.mark.parametrize("value", [0, 3, "2", True])
def test_graph_rejects_invalid_protocol(value):
    raw = material_graph().model_dump(mode="json", by_alias=True)
    raw["messaging_version"] = value
    with pytest.raises(ValueError):
        WorkflowGraph.model_validate(raw)


@pytest.mark.parametrize("node_type,operation,started", [
    ("instrument_task", "experiment.execute", "experiment.started"),
    ("data_collect", "data.collect", "data.collect.started"),
    ("data_parse", "data.parse", "data.parse.started"),
    ("data_upload", "data.upload", "data.upload.started"),
])
def test_business_names_and_payload(node_type, operation, started):
    p = protocol()
    assert p.operation_for_type(node_type) == operation
    assert p.business_event(operation, "node.started") == started
    original = command(node_type)
    body = p.event_payload(original, "node.started", {})
    assert body == {"messaging_version": 2, "operation": operation, "business_event": started}
    event = original.model_copy(update={"message_type": "node.started", "payload": body})
    assert p.validate_business_event(event, original) == {}


@pytest.mark.parametrize("mutate", [
    lambda body: {}, lambda body: {**body, "messaging_version": 1},
    lambda body: {**body, "operation": "data.collect"},
    lambda body: {**body, "business_event": "experiment.completed"},
    lambda body: {**body, "messaging_version": True},
])
def test_event_cannot_override_pinned_protocol(mutate):
    original = command()
    body = protocol().event_payload(original, "node.started", {})
    event = original.model_copy(update={"message_type": "node.started", "payload": mutate(body)})
    with pytest.raises(ValueError):
        protocol().validate_business_event(event, original)


def test_legacy_payload_and_versioned_routes():
    p = protocol()
    original = command(version=1)
    assert "messaging_version" not in original.payload
    body = p.event_payload(original, "node.completed", {"outputs": {"result": {"x": 1}}})
    assert body == {"outputs": {"result": {"x": 1}}}
    assert p.validate_business_event(original.model_copy(update={"message_type": "node.completed", "payload": body}), original) == body
    node = material_graph().nodes[-1]
    assert p.command_topic("test", node, 1) == "test.parse.commands"
    assert p.command_topic("test", node, 2) == "test.commands.parser-worker"


def test_cancel_metadata_and_unsupported_names():
    original = command("data_collect")
    cancel = original.model_copy(update={"message_type": "command.cancel", "payload": {
        **protocol().command_metadata("data_collect", 2), "require_cancellation_tombstone": True,
    }})
    assert protocol().event_payload(cancel, "node.cancelled", {})["business_event"] == "data.collect.cancelled"
    with pytest.raises(ValueError): protocol().operation_for_type("join")
    with pytest.raises(ValueError): protocol().business_event("experiment.execute", "command.execute")
