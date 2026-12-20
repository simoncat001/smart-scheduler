"""Small external messages backed by the scheduler's immutable command snapshot."""

from datetime import datetime
import json
from typing import Literal

from pydantic import Field, JsonValue, field_validator, model_validator
from sqlalchemy import select

from app.workflows.definitions import canonical_json
from app.workflows.models import MessageOutbox, NodeAttempt
from app.workflows.protocol import command_operation, event_payload
from app.workflows.schemas import Identifier, MessageEnvelope, StrictModel


WIRE_PROTOCOL = "compact-v1-node-id"
LEGACY_WIRE_PROTOCOL = "compact-v1"


class _CompactModel(StrictModel):
    version: Literal[1]
    command_id: str
    gateway_id: Identifier
    node_id: Identifier | None = None

    @field_validator("node_id")
    @classmethod
    def supplied_node_id(cls, value):
        if value is None:
            raise ValueError("node_id must be a node identifier when supplied")
        return value

    @field_validator("version", mode="before")
    @classmethod
    def strict_version(cls, value):
        if type(value) is not int or value != 1:
            raise ValueError("unsupported compact protocol version")
        return value

    @field_validator("command_id")
    @classmethod
    def canonical_command_id(cls, value):
        return MessageEnvelope.uuid_identity(value)


class CompactCommand(_CompactModel):
    type: Literal["execute", "cancel"]
    run_id: str
    operation: Literal["experiment.execute", "data.parse"]
    expires_at: datetime
    params: dict[str, JsonValue] | None = None
    reason: str | None = Field(default=None, max_length=2000)

    @field_validator("run_id")
    @classmethod
    def canonical_run_id(cls, value):
        return MessageEnvelope.uuid_identity(value)

    @field_validator("expires_at")
    @classmethod
    def aware_expiry(cls, value):
        return MessageEnvelope.timezone_required(value)

    @model_validator(mode="after")
    def command_body(self):
        if self.type == "execute" and (self.params is None or "reason" in self.model_fields_set):
            raise ValueError("execute requires params and cannot carry a cancellation reason")
        if self.type == "cancel" and "params" in self.model_fields_set:
            raise ValueError("cancel cannot carry execute parameters")
        return self


class CompactEvent(_CompactModel):
    event_id: str = Field(min_length=1, max_length=128)
    status: Literal["accepted", "started", "collecting", "progress", "completed", "failed", "cancelled", "needs_attention"]
    occurred_at: datetime
    outputs: dict[str, JsonValue] | None = None
    error: str | None = Field(default=None, max_length=2000)
    progress: JsonValue = None
    note: str | None = None

    @field_validator("occurred_at")
    @classmethod
    def aware_occurrence(cls, value):
        return MessageEnvelope.timezone_required(value)

    @model_validator(mode="after")
    def status_body(self):
        supplied = self.model_fields_set & {"outputs", "error", "progress", "note"}
        allowed = {"completed": {"outputs"}, "failed": {"error"}, "needs_attention": {"error"},
                   "cancelled": {"error"}, "progress": {"progress", "note"}}.get(self.status, set())
        if supplied - allowed:
            raise ValueError("fields do not belong to the reported status")
        if self.status == "completed" and self.outputs is None:
            raise ValueError("completed requires outputs")
        if self.status in {"failed", "needs_attention"} and self.error is None:
            raise ValueError("failure or uncertainty requires an error")
        if "error" in supplied and self.error is None:
            raise ValueError("error must be a string")
        return self


def uses_compact_protocol(command: MessageEnvelope) -> bool:
    marker = command.payload.get("wire_protocol")
    if marker is None:
        return False
    if (marker not in (WIRE_PROTOCOL, LEGACY_WIRE_PROTOCOL) or command.adapter_id != "kafka_gateway" or
            command.fencing_generation is not None or command.payload.get("completion_policy") != "collection" or
            command_operation(command) not in {"experiment.execute", "data.parse"}):
        raise ValueError("invalid frozen compact executor contract")
    return True


def encode_command(command: MessageEnvelope) -> CompactCommand:
    if not uses_compact_protocol(command):
        raise ValueError("command does not use the compact protocol")
    if command.message_type not in {"command.execute", "command.cancel"}:
        raise ValueError("unsupported compact command")
    data = {"version": 1, "type": command.message_type.removeprefix("command."),
            "command_id": command.command_id, "run_id": command.run_id, "gateway_id": command.gateway_id,
            "operation": command_operation(command), "expires_at": command.expires_at}
    if command.payload.get("wire_protocol") == WIRE_PROTOCOL:
        data["node_id"] = command.node_id
    if command.message_type == "command.execute":
        from app.workflows.executors import command_spec

        command_spec(command)
        config, inputs = command.payload["config"], command.payload["inputs"]
        context = command.payload["execution_context"]
        if config.keys() & inputs.keys() or {"sample_id", "experiment_batch_id"} & (config.keys() | inputs.keys()):
            raise ValueError("compact parameter names conflict")
        data["params"] = {**config, **inputs, "sample_id": context["sample_id"],
                          "experiment_batch_id": context["experiment_batch_id"]}
        if command.payload.get("runtime_params"):
            if "runtime_params" in data["params"]:
                raise ValueError("compact runtime parameter name conflicts")
            data["params"]["runtime_params"] = command.payload["runtime_params"]
    else:
        if command.payload.get("require_cancellation_tombstone") is not True:
            raise ValueError("cancel requires durable cancellation")
        if command.payload.get("reason") is not None:
            data["reason"] = command.payload["reason"]
    return CompactCommand.model_validate(data)


def encode_outbox(raw: str) -> bytes:
    data = json.loads(raw)
    payload = data.get("payload") if isinstance(data, dict) else None
    if not isinstance(payload, dict) or "wire_protocol" not in payload:
        return raw.encode("utf-8")
    command = MessageEnvelope.model_validate_json(raw)
    message = encode_command(command)
    return canonical_json(message.model_dump(mode="json", exclude_none=True)).encode("utf-8")


def original_command(session, command_id: str, *, topic_prefix: str | None = None) -> MessageEnvelope:
    attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.command_id == command_id))
    if attempt is None:
        raise ValueError("unknown executor command")
    command = MessageEnvelope.model_validate_json(attempt.command_json)
    if command.message_type != "command.execute" or command.command_id != command_id or not uses_compact_protocol(command):
        raise ValueError("command does not match a compact attempt")
    if topic_prefix is not None:
        outbox = session.get(MessageOutbox, command_id)
        if outbox is None or outbox.topic != f"{topic_prefix}.commands.{command.gateway_id}" or outbox.message_key != command.node_run_id:
            raise ValueError("command belongs to another Kafka namespace")
    return command


def decode_event(event: CompactEvent, command: MessageEnvelope) -> MessageEnvelope:
    if not uses_compact_protocol(command) or event.command_id != command.command_id or event.gateway_id != command.gateway_id:
        raise ValueError("event belongs to another command or executor")
    if command.payload.get("wire_protocol") == WIRE_PROTOCOL and event.node_id is None:
        raise ValueError("node_id is required for this command")
    if event.node_id is not None and event.node_id != command.node_id:
        raise ValueError("event belongs to another workflow node")
    kind = f"node.{event.status}"
    body = {name: getattr(event, name) for name in ("outputs", "error", "progress", "note")
            if name in event.model_fields_set}
    data = command.model_dump(mode="python")
    data.update(message_id=event.event_id, message_type=kind, occurred_at=event.occurred_at,
                expires_at=None, payload=event_payload(command, kind, body))
    return MessageEnvelope.model_validate(data)


def command_from_wire(session, raw: str, *, topic_prefix: str | None = None) -> MessageEnvelope:
    data = json.loads(raw)
    if not isinstance(data, dict) or "version" not in data:
        return MessageEnvelope.model_validate_json(raw)
    wire = CompactCommand.model_validate_json(raw)
    command = original_command(session, wire.command_id, topic_prefix=topic_prefix)
    if command.payload.get("wire_protocol") == WIRE_PROTOCOL and wire.node_id is None:
        raise ValueError("node_id is required for this command")
    if wire.type == "execute":
        expected = encode_command(command)
        expected_data = expected.model_dump(mode="json", exclude_none=True)
        if wire.node_id is not None:
            expected_data["node_id"] = command.node_id
        if wire.model_dump(mode="json", exclude_none=True) != expected_data:
            raise ValueError("compact execute differs from its frozen snapshot")
        return command
    if wire.run_id != command.run_id or wire.gateway_id != command.gateway_id or wire.operation != command_operation(command):
        raise ValueError("cancel belongs to another execution")
    if wire.node_id is not None and wire.node_id != command.node_id:
        raise ValueError("cancel belongs to another workflow node")
    payload = {name: command.payload[name] for name in ("messaging_version", "operation", "completion_policy", "wire_protocol")}
    payload.update(require_cancellation_tombstone=True, reason=wire.reason)
    return command.model_copy(update={"message_type": "command.cancel", "expires_at": wire.expires_at, "payload": payload})
