"""Ordinary experiment workflows use compact receivers without real Kafka or equipment."""
import json
from uuid import uuid4

import pytest

from app.models import Execution, Schedule
from app.workflows.compact import command_from_wire, encode_outbox
from app.workflows.definitions import DefinitionService
from app.workflows.models import MessageOutbox, WorkflowRun
from app.workflows.runs import WorkflowRunService
from app.workflows.schemas import EventDisposition, PortDefinition, WorkflowGraph
from test_compact_protocol import database, event, ingest, publish, NOW
from workflow_fixtures import command_for, node_run, outboxes


def experiment_graph(*, coordinates=False, collection=True, adapter="kafka_gateway", version=2):
    port = {"schema": {}}
    device = "ellipsometer" if coordinates else "xrd"
    experiment_id = "experiment" if coordinates else "xrd"

    def node(node_id, action, gateway):
        return {"id": node_id, "type": "instrument_task", "label": node_id,
                "completion_policy": "collection" if collection else None,
                "config": {"instrument_code": device, "action": action},
                "executor": {"kind": "device", "gateway_id": gateway, "adapter_id": adapter},
                "outputs": {"result": port}}

    measurement = node(experiment_id, "execute", "ellipsometer-01-measure" if coordinates else "xrd-01")
    nodes, edges = [measurement], []
    if coordinates:
        positioning = node("generate_coordinates", "generate_coordinates", "ellipsometer-01-position")
        positioning["outputs"] = {"coordinates": port}
        measurement["inputs"] = {"coordinates": port}
        nodes.insert(0, positioning)
        edges.append({"source": "generate_coordinates", "target": "experiment",
                      "source_port": "coordinates", "target_port": "coordinates"})
    return WorkflowGraph.model_validate({"messaging_version": version, "nodes": nodes, "edges": edges})


def start_graph(database, graph, *, node_runtime_params=None):
    request_id = str(uuid4())
    with database.session_factory.begin() as session:
        draft = DefinitionService(session).create("实验调度", graph)
        result = WorkflowRunService(session, "test").start(
            draft.id, draft.revision, request_id, NOW, node_runtime_params=node_runtime_params)
        return draft.id, draft.revision, request_id, result["run_id"]


def test_xrd_run_publishes_compact_and_accepts_receiver_lifecycle(database):
    _, _, _, run_id = start_graph(database, experiment_graph())
    sent, transport = publish(database)
    assert sent == 1
    topic, key, raw = transport.sent[0]
    wire = json.loads(raw)
    assert wire.get("type") == "execute"
    assert wire["version"] == 1 and wire["node_id"] == "xrd"
    assert wire["operation"] == "experiment.execute"
    assert wire["gateway_id"] == "xrd-01" and topic == "test.commands.xrd-01"
    assert wire["params"]["instrument_code"] == "xrd"
    assert wire["params"]["action"] == "execute"
    assert "payload" not in wire
    with database.session_factory() as session:
        command = command_for(session, run_id, "xrd")
        assert key == command.node_run_id
        assert command_from_wire(session, raw.decode(), topic_prefix="test").command_id == command.command_id
    for status, expected in [("accepted", "accepted"), ("started", "running"), ("collecting", "collecting")]:
        assert ingest(database, event(command, status)) == EventDisposition.APPLIED
        with database.session_factory() as session:
            assert node_run(session, run_id, "xrd").status == expected
    completed = event(command, "completed", outputs={"result": {"scan": "finished"}})
    assert ingest(database, completed) == EventDisposition.APPLIED
    assert ingest(database, completed) == EventDisposition.DUPLICATE
    with database.session_factory() as session:
        assert session.get(WorkflowRun, run_id).status == "completed"
        execution = session.get(Execution, run_id)
        assert session.get(Schedule, execution.schedule_id).status == "paused"


def test_coordinates_are_passed_to_measurement_on_its_separate_gateway(database):
    _, _, _, run_id = start_graph(database, experiment_graph(coordinates=True))
    sent, transport = publish(database)
    assert sent == 1
    first_wire = json.loads(transport.sent[0][2])
    assert first_wire.get("type") == "execute"
    assert first_wire["node_id"] == "generate_coordinates"
    assert first_wire["params"]["action"] == "generate_coordinates"
    assert transport.sent[0][0] == "test.commands.ellipsometer-01-position"
    with database.session_factory() as session:
        command = command_for(session, run_id, "generate_coordinates")
    assert ingest(database, event(command, "accepted")) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert node_run(session, run_id, "experiment").status == "waiting_dependencies"
        assert len(outboxes(session)) == 1
    coordinates = [{"x": 1.5, "y": 2.0}]
    completion = event(command, "completed", outputs={"coordinates": coordinates})
    assert ingest(database, completion) == EventDisposition.APPLIED
    assert ingest(database, completion) == EventDisposition.DUPLICATE
    sent, transport = publish(database)
    assert sent == 1
    second_wire = json.loads(transport.sent[0][2])
    assert second_wire["type"] == "execute" and second_wire["node_id"] == "experiment"
    assert transport.sent[0][0] == "test.commands.ellipsometer-01-measure"
    assert second_wire["gateway_id"] == "ellipsometer-01-measure"
    assert second_wire["params"]["action"] == "execute"
    assert second_wire["params"]["coordinates"] == coordinates
    with database.session_factory() as session:
        measurement = command_for(session, run_id, "experiment")
    assert ingest(database, event(measurement, "completed", outputs={"result": {"measured": True}})) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert session.get(WorkflowRun, run_id).status == "completed"


@pytest.mark.parametrize("identity", [{"node_id": "experiment"}, {"gateway_id": "other"}, {"node_id": None}])
def test_compact_xrd_rejects_wrong_receipt_identity(database, identity):
    _, _, _, run_id = start_graph(database, experiment_graph())
    with database.session_factory() as session:
        command = command_for(session, run_id, "xrd")
    assert ingest(database, event(command, "accepted")) == EventDisposition.APPLIED
    bad_event = {**event(command, "completed", outputs={"result": {}}), **identity}
    assert ingest(database, bad_event) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert node_run(session, run_id, "xrd").status == "accepted"


@pytest.mark.parametrize("options", [{"collection": False}, {"collection": False, "version": 1}, {"adapter": "simulator"}])
def test_non_compact_workflows_keep_full_envelopes(database, options):
    start_graph(database, experiment_graph(**options))
    sent, transport = publish(database)
    assert sent == 1
    assert json.loads(transport.sent[0][2])["message_type"] == "command.execute"


@pytest.mark.parametrize("input_name,parameters", [
    ("sample_id", None), ("experiment_batch_id", None),
    ("instrument_code", None), ("action", None),
    ("runtime_params", {"xrd": {"scan_speed": 2}}),
])
def test_flattening_collisions_preserve_publishable_full_envelopes(database, input_name, parameters):
    graph = experiment_graph()
    graph.nodes[0].inputs[input_name] = PortDefinition()
    graph.nodes[0].input_values[input_name] = "user input"
    start_graph(database, graph, node_runtime_params=parameters)
    sent, transport = publish(database)
    assert sent == 1
    wire = json.loads(transport.sent[0][2])
    assert wire["message_type"] == "command.execute"
    assert wire["payload"]["inputs"][input_name] == "user input"


def test_runtime_params_input_without_actual_runtime_settings_can_use_compact(database):
    graph = experiment_graph()
    graph.nodes[0].inputs["runtime_params"] = PortDefinition()
    graph.nodes[0].input_values["runtime_params"] = {"custom": True}
    start_graph(database, graph)
    sent, transport = publish(database)
    assert sent == 1
    wire = json.loads(transport.sent[0][2])
    assert wire["type"] == "execute"
    assert wire["params"]["runtime_params"] == {"custom": True}


def test_draft_change_and_idempotent_retry_preserve_existing_command_format(database):
    definition_id, revision, request_id, run_id = start_graph(database, experiment_graph(collection=False))
    with database.session_factory.begin() as session:
        original = command_for(session, run_id, "xrd")
        original_bytes = encode_outbox(session.get(MessageOutbox, original.message_id).envelope_json)
        saved = DefinitionService(session).save(definition_id, revision, experiment_graph())
        service = WorkflowRunService(session, "test")
        repeated = service.start(definition_id, revision, request_id, NOW)
        assert repeated["run_id"] == run_id
        assert encode_outbox(session.get(MessageOutbox, original.message_id).envelope_json) == original_bytes
        assert json.loads(original_bytes)["message_type"] == "command.execute"
        new_run = service.start(definition_id, saved.revision, str(uuid4()), NOW)
        new_command = command_for(session, new_run["run_id"], "xrd")
        new_wire = json.loads(encode_outbox(session.get(MessageOutbox, new_command.message_id).envelope_json))
        assert new_wire.get("type") == "execute"
        assert new_wire["command_id"] != original.command_id
