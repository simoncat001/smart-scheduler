import threading
import time
from types import SimpleNamespace

import pytest

from app.config import KafkaSettings, Settings
from app.database import Database


def module():
    from app.workflows import embedded
    return embedded


def wait_for(predicate):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    assert predicate()


@pytest.fixture
def database(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'embedded.db'}")
    database.create_schema()
    yield database
    database.dispose()


class Lock:
    mutex = threading.Lock()
    owner = None

    def __init__(self, *args):
        self.lost = False
        self.closed = False

    def acquire(self):
        with self.mutex:
            if Lock.owner is None:
                Lock.owner = self
            return Lock.owner is self

    def is_owner(self):
        return Lock.owner is self and not self.lost

    def close(self):
        with self.mutex:
            if Lock.owner is self:
                Lock.owner = None
            self.closed = True


class Clients:
    def __init__(self):
        self.fail = False
        self.published = 0
        self.polls = 0
        self.closed = []
        self.active = 0
        self.provisioned = []
        self.fail_delivery = False

    def provisioner(self, _settings):
        clients = self
        class Provisioner:
            def ensure(self, topics):
                clients.provisioned.append(topics)
                if clients.fail:
                    raise RuntimeError("secret-password@private-host")
        return Provisioner()

    def transport(self, _settings):
        clients = self
        class Transport:
            def publish(self, *args):
                clients.published += 1
                if clients.fail_delivery:
                    raise RuntimeError("private-host delivery failed")
            def close(self):
                clients.closed.append("publisher")
        return Transport()

    def consumer(self, _settings):
        clients = self
        clients.active += 1
        class Consumer:
            def poll(self, timeout):
                clients.polls += 1
                time.sleep(0.01)
                if clients.fail:
                    raise RuntimeError("secret-password@private-host")
                return None
            def close(self):
                clients.active -= 1
                clients.closed.append("events")
        return Consumer()


def controller(database, clients, monkeypatch):
    cls = module().EmbeddedMessaging
    monkeypatch.setattr(cls, "validate_database", lambda self: None)
    settings = Settings(messaging_enabled=True, scheduler_enabled=False,
                        kafka=KafkaSettings(reconcile_interval_seconds=1, reconnect_interval_seconds=1,
                                           poll_interval_seconds=0.1))
    return cls(database, settings, ownership_factory=Lock,
               provisioner_factory=clients.provisioner, transport_factory=clients.transport,
               consumer_factory=clients.consumer)


def test_disabled_never_constructs_clients(database):
    def forbidden(*args):
        raise AssertionError("disabled client construction")
    service = module().EmbeddedMessaging(database, Settings(), ownership_factory=forbidden)
    service.start()
    service.stop()
    assert service.health()["enabled"] is False


def test_sqlite_runtime_rejected(database):
    service = module().EmbeddedMessaging(database, Settings(messaging_enabled=True))
    with pytest.raises(ValueError, match="MySQL"):
        service.start()


def test_owner_standby_takeover_and_shutdown(database, monkeypatch):
    Lock.owner = None
    first_clients, second_clients = Clients(), Clients()
    first, second = controller(database, first_clients, monkeypatch), controller(database, second_clients, monkeypatch)
    try:
        first.start()
        wait_for(lambda: first.health()["state"] == "running")
        second.start()
        wait_for(lambda: second.health()["state"] == "standby")
        assert first_clients.active == 1
        assert second_clients.active == 0
        first.stop()
        assert first_clients.active == 0
        assert first.health()["state"] == "stopped"
        wait_for(lambda: second.health()["state"] == "running")
        assert second_clients.active == 1
    finally:
        first.stop()
        second.stop()
    assert Lock.owner is None
    assert first_clients.closed.count("events") == 1


def test_broker_outage_and_recovery_is_sanitized(database, monkeypatch):
    Lock.owner = None
    clients = Clients()
    clients.fail = True
    service = controller(database, clients, monkeypatch)
    try:
        service.start()
        wait_for(lambda: service.health()["state"] == "degraded")
        assert service.health()["broker"]["status"] == "offline"
        assert "secret" not in str(service.health())
        clients.fail = False
        wait_for(lambda: service.health()["state"] == "running")
        clients.fail = True
        wait_for(lambda: service.health()["state"] == "degraded")
        assert service.health()["broker"]["status"] == "offline"
    finally:
        service.stop()


def test_lock_loss_drains_before_reacquisition(database, monkeypatch):
    Lock.owner = None
    clients = Clients()
    service = controller(database, clients, monkeypatch)
    try:
        service.start()
        wait_for(lambda: service.health()["state"] == "running")
        old_owner = Lock.owner
        old_owner.lost = True
        wait_for(lambda: old_owner.closed)
        assert clients.closed.count("events") >= 1
        wait_for(lambda: service.health()["state"] == "running" and Lock.owner is not None and Lock.owner is not old_owner)
        assert clients.active == 1
    finally:
        service.stop()


def test_lock_uses_same_connection_and_no_implicit_reconnect():
    calls = []
    class Connection:
        def scalar(self, statement, parameters=None):
            calls.append(str(statement))
            if "GET_LOCK" in str(statement): return 1
            if "CONNECTION_ID" in str(statement) and "IS_USED_LOCK" not in str(statement): return 17
            if "IS_USED_LOCK" in str(statement): return 17
            return 1
        def close(self): calls.append("close")
        def invalidate(self): calls.append("invalidate")
    class Engine:
        def connect(self): return Connection()
        def dispose(self): calls.append("dispose")
    lock = module().MySQLOwnership(SimpleNamespace(url="mysql+pymysql://u:secret@h/db"), "test",
                                   connection_engine=Engine())
    assert lock.acquire()
    assert lock.is_owner()
    lock.close()
    assert sum("GET_LOCK" in call for call in calls) == 1
    assert any("RELEASE_LOCK" in call for call in calls)
    assert calls[-1] == "dispose"


def test_delivery_failure_retains_identity_and_degrades_health(database, monkeypatch):
    from sqlalchemy import select
    from app.models import utcnow
    from app.workflows.engine import WorkflowEngine
    from app.workflows.models import MessageOutbox
    from workflow_fixtures import make_execution
    with database.session_factory.begin() as session:
        execution, version = make_execution(session)
        WorkflowEngine(session).start(execution, version, utcnow())
        command = session.scalar(select(MessageOutbox))
        identity = command.message_id
    Lock.owner = None
    clients = Clients()
    clients.fail_delivery = True
    service = controller(database, clients, monkeypatch)
    try:
        service.start()
        wait_for(lambda: service.health()["state"] == "degraded" and clients.published > 0)
        with database.session_factory() as session:
            row = session.get(MessageOutbox, identity)
            assert row.status == "pending"
            assert row.message_id == identity
            assert row.attempts >= 1
    finally:
        service.stop()


def test_embedded_publisher_does_not_claim_foreign_namespace(database):
    from app.models import utcnow
    from app.workflows.messaging import OutboxPublisher
    from app.workflows.models import MessageOutbox
    with database.session_factory.begin() as session:
        session.add(MessageOutbox(message_id="foreign", topic="other.events", message_key="x",
                                  envelope_json="{}", next_attempt_at=utcnow()))
    transport = Clients().transport(None)
    publisher = OutboxPublisher(database.session_factory, transport, topic_prefix="scheduler")
    assert publisher.publish_batch(utcnow(), limit=1) == 0
    with database.session_factory() as session:
        row = session.get(MessageOutbox, "foreign")
        assert row.attempts == 0
        assert row.status == "pending"


def test_shutdown_retains_lock_until_inflight_publish_exits(database, monkeypatch):
    from sqlalchemy import select
    from app.models import utcnow
    from app.workflows.engine import WorkflowEngine
    from app.workflows.models import MessageOutbox
    from workflow_fixtures import make_execution
    with database.session_factory.begin() as session:
        execution, version = make_execution(session)
        WorkflowEngine(session).start(execution, version, utcnow())
        identity = session.scalar(select(MessageOutbox.message_id))
    entered, release = threading.Event(), threading.Event()
    clients = Clients()
    original_factory = clients.transport
    def transport(settings):
        result = original_factory(settings)
        def publish(*args):
            entered.set()
            assert release.wait(4)
        result.publish = publish
        return result
    clients.transport = transport
    Lock.owner = None
    service = controller(database, clients, monkeypatch)
    stopper = None
    try:
        service.start()
        assert entered.wait(3)
        owner = Lock.owner
        stopper = threading.Thread(target=service.stop)
        stopper.start()
        wait_for(lambda: service.health()["state"] == "stopping")
        assert Lock.owner is owner
        assert not owner.closed
        release.set()
        stopper.join(4)
        assert not stopper.is_alive()
        assert owner.closed
        with database.session_factory() as session:
            assert session.get(MessageOutbox, identity).status == "sent"
    finally:
        release.set()
        if stopper is not None: stopper.join(4)
        service.stop()


def test_enabled_api_remains_usable_during_outage_and_does_not_dispatch(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from app.main import create_app
    from app.services.scheduler import SchedulerService
    from app.workflows.engine import WorkflowEngine
    embedded = module()
    real_class = embedded.EmbeddedMessaging
    monkeypatch.setattr(real_class, "validate_database", lambda self: None)
    clients = Clients()
    clients.fail = True
    Lock.owner = None
    def factory(database, settings):
        return real_class(database, settings, ownership_factory=Lock, provisioner_factory=clients.provisioner,
                          transport_factory=clients.transport, consumer_factory=clients.consumer)
    def forbidden(*args, **kwargs):
        raise AssertionError("messaging must not tick schedules")
    monkeypatch.setattr(embedded, "EmbeddedMessaging", factory)
    monkeypatch.setattr(SchedulerService, "dispatch_due_schedules", forbidden)
    monkeypatch.setattr(WorkflowEngine, "tick_schedules", forbidden)
    settings = Settings(database_url=f"sqlite:///{tmp_path / 'api.db'}", messaging_enabled=True,
                        scheduler_enabled=False, kafka=KafkaSettings(reconnect_interval_seconds=1))
    with TestClient(create_app(settings)) as client:
        wait_for(lambda: client.get("/api/v1/messaging/health").json()["embedded"]["state"] == "degraded")
        assert client.get("/api/v1/schedules").status_code == 200
        assert client.get("/api/v1/executions").json() == []
    assert Lock.owner is None


def test_missing_mysql_schema_is_rejected_before_clients(database, monkeypatch):
    service = module().EmbeddedMessaging(database, Settings(messaging_enabled=True))
    monkeypatch.setattr(database.engine.dialect, "name", "mysql")
    monkeypatch.setattr(module(), "inspect", lambda engine: SimpleNamespace(has_table=lambda name: False))
    with pytest.raises(ValueError, match="initialize workflow schema"):
        service.start()
    assert service._thread is None


def test_lock_namespace_ignores_connection_alias_and_credentials():
    engine = SimpleNamespace(dispose=lambda: None)
    first = module().MySQLOwnership(SimpleNamespace(url="mysql+pymysql://one:x@localhost/test_db"),
                                   "scheduler", connection_engine=engine)
    second = module().MySQLOwnership(SimpleNamespace(url="mysql+pymysql://two:y@127.0.0.1:3306/test_db"),
                                    "scheduler", connection_engine=engine)
    assert first.name == second.name
    assert len(first.name.encode()) <= 64
    third = module().MySQLOwnership(SimpleNamespace(url="mysql+pymysql://one:x@localhost/other_db"),
                                   "scheduler", connection_engine=engine)
    assert third.name != first.name


def test_delivery_backoff_idle_cycles_do_not_clear_degradation(database, monkeypatch):
    from datetime import timedelta
    from app.models import utcnow
    from app.workflows.engine import WorkflowEngine
    from app.workflows.models import MessageOutbox
    from sqlalchemy import select
    from workflow_fixtures import make_execution
    with database.session_factory.begin() as session:
        execution, version = make_execution(session)
        WorkflowEngine(session).start(execution, version, utcnow())
        identity = session.scalar(select(MessageOutbox.message_id))
    Lock.owner = None
    clients = Clients()
    clients.fail_delivery = True
    service = controller(database, clients, monkeypatch)
    try:
        service.start()
        wait_for(lambda: clients.published >= 1 and service.health()["state"] == "degraded")
        with database.session_factory.begin() as session:
            session.get(MessageOutbox, identity).next_attempt_at = utcnow() + timedelta(minutes=10)
        # Consumer/metadata and idle publication cycles run during delivery backoff.
        previous_polls = clients.polls
        wait_for(lambda: clients.polls > previous_polls + 20)
        time.sleep(1.2)
        assert service.health()["state"] == "degraded"
        clients.fail_delivery = False
        with database.session_factory.begin() as session:
            session.get(MessageOutbox, identity).next_attempt_at = utcnow()
        wait_for(lambda: service.health()["state"] == "running")
        with database.session_factory() as session:
            assert session.get(MessageOutbox, identity).status == "sent"
    finally:
        service.stop()


@pytest.mark.parametrize("prefix", ["scheduler", "scheduler_test"])
def test_parent_prefix_does_not_claim_child_messages(database, prefix):
    from app.models import utcnow
    from app.workflows.messaging import OutboxPublisher
    from app.workflows.models import MessageOutbox
    with database.session_factory.begin() as session:
        session.add(MessageOutbox(message_id="child", topic=f"{prefix}.child.events", message_key="x",
                                  envelope_json="{}", next_attempt_at=utcnow()))
    publisher = OutboxPublisher(database.session_factory, Clients().transport(None), topic_prefix=prefix)
    assert publisher.publish_batch(utcnow(), limit=1) == 0
    with database.session_factory() as session:
        row = session.get(MessageOutbox, "child")
        assert row.status == "pending"
        assert row.attempts == 0
        assert row.lease_owner is None
