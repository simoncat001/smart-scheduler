"""Versioned routes and business names derived from immutable task descriptors."""

OPERATIONS = {
    "instrument_task": "experiment.execute", "data_collect": "data.collect",
    "data_parse": "data.parse", "data_upload": "data.upload",
}
METADATA_KEYS = {"messaging_version", "operation", "business_event", "completion_policy"}
EVENT_STAGES = {"accepted", "started", "progress", "completed", "failed", "cancelled", "needs_attention"}


def messaging_version(value=1) -> int:
    if type(value) is not int or value not in (1, 2):
        raise ValueError("invalid messaging_version")
    return value


def operation_for_type(node_type: str) -> str:
    if not isinstance(node_type, str) or node_type not in OPERATIONS:
        raise ValueError("node has no supported business operation")
    return OPERATIONS[node_type]


def business_event(operation: str, message_type: str) -> str:
    stage = message_type.removeprefix("node.")
    if operation not in OPERATIONS.values() or not message_type.startswith("node.") or stage not in EVENT_STAGES:
        raise ValueError("invalid business event")
    namespace = "experiment" if operation == "experiment.execute" else operation
    return f"{namespace}.{stage}"


def command_metadata(node_type: str, version: int) -> dict:
    return {"messaging_version": 2, "operation": operation_for_type(node_type)} if messaging_version(version) == 2 else {}


def command_operation(command) -> str | None:
    from app.workflows.lifecycle import requires_collection

    requires_collection(command)
    version = messaging_version(command.payload.get("messaging_version", 1))
    if version == 1:
        if METADATA_KEYS & command.payload.keys():
            raise ValueError("legacy command contains incompatible business metadata")
        return None
    operation = command.payload.get("operation")
    if operation not in OPERATIONS.values() or "business_event" in command.payload:
        raise ValueError("invalid pinned business operation")
    if command.message_type == "command.execute" and operation != operation_for_type(command.payload.get("node_type")):
        raise ValueError("operation does not match pinned node")
    return operation


def command_topic(prefix: str, node, version: int = 1) -> str:
    from app.workflows.engine import validate_topic_prefix

    validate_topic_prefix(prefix)
    operation_for_type(node.type)
    if node.executor is None:
        raise ValueError("command node has no executor")
    if messaging_version(version) == 1 and node.executor.kind == "compute":
        return f"{prefix}.parse.commands"
    return f"{prefix}.commands.{node.executor.gateway_id}"


def event_payload(command, kind: str, payload: dict) -> dict:
    from app.workflows.lifecycle import expected_business_event, requires_collection

    if kind == "node.collecting" and not requires_collection(command):
        raise ValueError("collecting requires the pinned collection lifecycle")
    operation = command_operation(command)
    if operation is None:
        return dict(payload)
    if METADATA_KEYS & payload.keys():
        raise ValueError("event body cannot override business metadata")
    return {**payload, "messaging_version": 2, "operation": operation,
            **({"completion_policy": "collection"} if requires_collection(command) else {}),
            "business_event": expected_business_event(command, kind)}


def validate_business_event(event, original_command) -> dict:
    from app.workflows.lifecycle import expected_business_event, requires_collection

    if event.message_type == "node.collecting" and not requires_collection(original_command):
        raise ValueError("collecting requires the pinned collection lifecycle")
    operation = command_operation(original_command)
    if operation is None:
        if METADATA_KEYS & event.payload.keys():
            raise ValueError("legacy event contains incompatible business metadata")
        return dict(event.payload)
    if (messaging_version(event.payload.get("messaging_version")) != 2 or
            event.payload.get("operation") != operation or
            event.payload.get("completion_policy") != original_command.payload.get("completion_policy") or
            event.payload.get("business_event") != expected_business_event(original_command, event.message_type)):
        raise ValueError("business event does not match pinned command")
    return {key: value for key, value in event.payload.items() if key not in METADATA_KEYS}
