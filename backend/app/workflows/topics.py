from __future__ import annotations

import re
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from sqlalchemy import select

from app.config import KafkaSettings
from app.workflows.definitions import RETIRED_MODEL_NODE_TYPE
from app.workflows.engine import validate_topic_prefix
from app.workflows.kafka import _connection_config
from app.workflows.models import MessageOutbox, WorkflowVersion
from app.workflows.schemas import WorkflowGraph
from app.workflows.protocol import command_topic, command_operation, messaging_version


def base_topics(prefix: str, *, include_legacy=True) -> set[str]:
    validate_topic_prefix(prefix)
    names = ("events", "dlq", "parse.commands") if include_legacy else ("events", "dlq")
    return {f"{prefix}.{name}" for name in names}


def validate_topic(topic: str, prefix: str) -> None:
    if topic in base_topics(prefix):
        return
    gateway = topic.removeprefix(f"{prefix}.commands.")
    if not topic.startswith(f"{prefix}.commands.") or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", gateway):
        raise ValueError("invalid or foreign Kafka topic")


def validated_outbox_topic(session, topic: str, raw: str, prefix: str) -> None:
    import json

    validate_topic(topic, prefix)
    if topic == f"{prefix}.dlq":
        body = json.loads(raw)
        if body.get("message_type") != "message.quarantined":
            raise ValueError("invalid DLQ route")
        return
    from app.workflows.compact import command_from_wire

    envelope = command_from_wire(session, raw, topic_prefix=prefix)
    if not envelope.message_type.startswith("command."):
        if topic != f"{prefix}.events":
            raise ValueError("invalid event route")
        return
    version = session.get(WorkflowVersion, envelope.workflow_version_id)
    if version is None:
        raise ValueError("unknown command version")
    graph = WorkflowGraph.model_validate_json(version.graph_json)
    if messaging_version(envelope.payload.get("messaging_version", 1)) != graph.messaging_version:
        raise ValueError("command contract does not match pinned graph")
    command_operation(envelope)
    node = next((node for node in graph.nodes if node.id == envelope.node_id), None)
    if node is None or node.executor is None or (
        node.executor.gateway_id != envelope.gateway_id or node.executor.adapter_id != envelope.adapter_id
        or node.completion_policy != envelope.payload.get("completion_policy")
        or command_topic(prefix, node, graph.messaging_version) != topic
    ):
        raise ValueError("invalid command ownership or route")


def required_topics(session, prefix: str) -> set[str]:
    graphs = [WorkflowGraph.model_validate_json(raw) for raw in session.scalars(select(WorkflowVersion.graph_json))]
    result = base_topics(prefix, include_legacy=not graphs or any(graph.messaging_version == 1 for graph in graphs))
    for graph in graphs:
        for node in graph.nodes:
            if node.executor is not None and node.type != RETIRED_MODEL_NODE_TYPE:
                result.add(command_topic(prefix, node, graph.messaging_version))
    for row in session.scalars(select(MessageOutbox).where(MessageOutbox.status.in_(["pending", "publishing"]))):
        try:
            validated_outbox_topic(session, row.topic, row.envelope_json, prefix)
        except (ValueError, TypeError, AttributeError):
            continue
        result.add(row.topic)
    return result


class TopicProvisioner:
    def __init__(self, settings: KafkaSettings, admin=None):
        self.settings = settings
        self.admin = admin if admin is not None else AdminClient({
            **_connection_config(settings), "socket.timeout.ms": settings.admin_timeout_seconds * 1000,
        })

    def ensure(self, topics: set[str]) -> None:
        for topic in topics:
            validate_topic(topic, self.settings.topic_prefix)
        timeout = self.settings.admin_timeout_seconds
        try:
            metadata = self.admin.list_topics(timeout=timeout)
            missing = sorted(topic for topic in topics if topic not in metadata.topics or metadata.topics[topic].error)
            if not missing:
                return
            if not self.settings.auto_create_topics:
                raise RuntimeError("Kafka topics unavailable; automatic creation disabled")
            futures = self.admin.create_topics([
                NewTopic(topic, num_partitions=self.settings.topic_partitions,
                         replication_factor=self.settings.topic_replication_factor) for topic in missing
            ], request_timeout=timeout, operation_timeout=timeout)
            deadline = time.monotonic() + timeout
            for topic in missing:
                try:
                    futures[topic].result(timeout=max(0, deadline - time.monotonic()))
                except KafkaException as error:
                    if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                        raise
        except Exception as error:
            if isinstance(error, RuntimeError) and str(error).startswith("Kafka topics unavailable"):
                raise RuntimeError("Kafka topics unavailable; automatic creation disabled") from None
            raise RuntimeError("Kafka topic provisioning failed") from None
