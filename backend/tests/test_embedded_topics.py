from concurrent.futures import Future
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException

from app.config import KafkaSettings, Settings, get_settings
from app.database import Database
from app.workflows.engine import WorkflowEngine
from app.workflows.models import MessageOutbox
from workflow_fixtures import NOW, make_execution


def topics_module():
    from app.workflows import topics
    return topics


def test_embedded_defaults_and_environment(monkeypatch):
    assert Settings().messaging_enabled is False
    assert KafkaSettings().auto_create_topics is False
    monkeypatch.setenv("SMART_CHEDULER_MESSAGING_ENABLED", "true")
    monkeypatch.setenv("SMART_CHEDULER_KAFKA_AUTO_CREATE_TOPICS", "true")
    monkeypatch.setenv("SMART_CHEDULER_KAFKA_TOPIC_PARTITIONS", "3")
    settings = get_settings()
    assert settings.messaging_enabled
    assert settings.kafka.auto_create_topics
    assert settings.kafka.topic_partitions == 3


@pytest.mark.parametrize("field,value", [
    ("topic_partitions", 0), ("topic_partitions", 129),
    ("topic_replication_factor", 0), ("topic_replication_factor", 11),
    ("admin_timeout_seconds", 0), ("admin_timeout_seconds", 31),
    ("reconcile_interval_seconds", 0), ("reconcile_interval_seconds", 301),
    ("reconnect_interval_seconds", 0), ("reconnect_interval_seconds", 301),
])
def test_invalid_bounds(field, value):
    with pytest.raises(ValueError):
        KafkaSettings(**{field: value})


def test_required_topics_include_published_gateways_not_arbitrary_outbox_routes(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'topics.db'}")
    database.create_schema()
    try:
        with database.session_factory.begin() as session:
            assert topics_module().required_topics(session, "test") == {
                "test.events", "test.dlq", "test.parse.commands",
            }
            execution, version = make_execution(session)
            WorkflowEngine(session, "test").start(execution, version, NOW)
            session.add(MessageOutbox(message_id="poison", topic="test.commands.stolen",
                                      message_key="x", envelope_json="{}", next_attempt_at=NOW))
            session.flush()
            assert topics_module().required_topics(session, "test") == {
                "test.events", "test.dlq", "test.parse.commands",
                "test.commands.device-gateway",
            }
    finally:
        database.dispose()


class Admin:
    def __init__(self, existing=(), error=None):
        self.existing = set(existing)
        self.error = error
        self.created = []

    def list_topics(self, **kwargs):
        assert 0 < kwargs["timeout"] <= 30
        assert "topic" not in kwargs
        return SimpleNamespace(topics={name: SimpleNamespace(error=None) for name in self.existing})

    def create_topics(self, topics, **kwargs):
        assert kwargs["request_timeout"] <= 30
        self.created.extend(topics)
        result = {}
        for topic in topics:
            future = Future()
            if self.error:
                future.set_exception(self.error)
            else:
                self.existing.add(topic.topic)
                future.set_result(None)
            result[topic.topic] = future
        return result


def test_provisioning_is_additive_and_idempotent():
    admin = Admin(["test.events"])
    provisioner = topics_module().TopicProvisioner(
        KafkaSettings(topic_prefix="test", auto_create_topics=True, topic_partitions=3), admin=admin)
    provisioner.ensure({"test.events", "test.dlq"})
    provisioner.ensure({"test.events", "test.dlq"})
    assert [item.topic for item in admin.created] == ["test.dlq"]
    assert admin.created[0].num_partitions == 3
    assert admin.created[0].replication_factor == 1


def test_already_exists_race_is_success():
    admin = Admin(error=KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)))
    topics_module().TopicProvisioner(KafkaSettings(auto_create_topics=True), admin).ensure({"scheduler.events"})


def test_disabled_creation_and_errors_are_sanitized():
    admin = Admin()
    with pytest.raises(RuntimeError, match="topics unavailable"):
        topics_module().TopicProvisioner(KafkaSettings(), admin).ensure({"scheduler.events"})
    assert admin.created == []
    admin.error = RuntimeError("secret-password@private-host")
    with pytest.raises(RuntimeError) as result:
        topics_module().TopicProvisioner(KafkaSettings(auto_create_topics=True), admin).ensure({"scheduler.events"})
    assert "secret" not in str(result.value)


@pytest.mark.parametrize("topic", ["foreign.events", "scheduler.commands.BAD", "scheduler.other", "scheduler.commands.a.b"])
def test_foreign_or_invalid_topics_never_reach_admin(topic):
    admin = Admin()
    with pytest.raises(ValueError):
        topics_module().TopicProvisioner(KafkaSettings(auto_create_topics=True), admin).ensure({topic})
    assert not admin.created
