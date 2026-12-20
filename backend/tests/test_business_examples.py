import json
from pathlib import Path

from app.workflows.engine import validated_ports
from app.workflows.executors import command_spec
from app.workflows.protocol import validate_business_event, command_topic
from app.workflows.schemas import MessageEnvelope
from app.workflows.collection import validate_collection_outputs


def test_documented_commands_and_events_validate_real_contract():
    path = Path(__file__).resolve().parents[2] / "docs/examples/executor-business-messages.json"
    examples = json.loads(path.read_text())
    assert len(examples) == 3
    for example in examples:
        command = MessageEnvelope.model_validate_json(json.dumps(example["command"]))
        spec = command_spec(command)
        assert command_topic("scheduler-test", spec, 2) == example["command_topic"]
        assert len(example["events"]) == 4
        for body in example["events"]:
            event = MessageEnvelope.model_validate_json(json.dumps(body))
            payload = validate_business_event(event, command)
            for key in ["run_id", "workflow_version_id", "node_id", "node_run_id", "attempt", "command_id", "gateway_id", "adapter_id"]:
                assert getattr(event, key) == getattr(command, key)
            if event.message_type == "node.completed":
                validated_ports(spec.outputs, payload["outputs"])
                validate_collection_outputs(command, spec, payload["outputs"])
