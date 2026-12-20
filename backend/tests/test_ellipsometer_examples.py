import json
from pathlib import Path

from app.workflows.engine import validated_ports
from app.workflows.executors import command_spec
from app.workflows.lifecycle import validate_result_scope
from app.workflows.protocol import validate_business_event
from app.workflows.schemas import MessageEnvelope


def test_complete_ellipsometer_examples_use_real_schemas_and_collection_contract():
    path = Path(__file__).resolve().parents[2] / "docs/examples/ellipsometer-messages.json"
    examples = json.loads(path.read_text())
    assert len(examples) == 2
    assert {item["command"]["payload"]["operation"] for item in examples} == {"experiment.execute", "data.parse"}
    for item in examples:
        command = MessageEnvelope.model_validate_json(json.dumps(item["command"]))
        spec = command_spec(command)
        assert spec.completion_policy == "collection"
        assert len(item["events"]) == 5
        for raw in item["events"]:
            event = MessageEnvelope.model_validate_json(json.dumps(raw))
            body = validate_business_event(event, command)
            for key in ["run_id", "workflow_version_id", "node_id", "node_run_id", "attempt", "command_id", "gateway_id", "adapter_id"]:
                assert getattr(event, key) == getattr(command, key)
            if event.message_type == "node.completed":
                assert event.payload["business_event"] == "data.collect.completed"
                validated_ports(spec.outputs, body["outputs"])
                validate_result_scope(command, body["outputs"])
