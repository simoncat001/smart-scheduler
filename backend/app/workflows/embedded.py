from __future__ import annotations

import hashlib
import threading
import time
from uuid import uuid4

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

from app.models import utcnow
from app.workflows.heartbeats import record_heartbeat
from app.workflows.kafka import KafkaTransport, consumer_config
from app.workflows.messaging import EventConsumer, OutboxPublisher
from app.workflows.models import WORKFLOW_TABLES, require_message_id_schema
from app.workflows.topics import TopicProvisioner, required_topics, validated_outbox_topic


def bounded_engine(engine):
    if engine.dialect.name == "postgresql":
        return create_engine(engine.url, poolclass=NullPool, connect_args={
            "connect_timeout": 5,
            "options": "-c statement_timeout=5000 -c lock_timeout=5000",
        })
    return create_engine(engine.url, poolclass=NullPool, connect_args={
        "connect_timeout": 5, "read_timeout": 5, "write_timeout": 5,
    })


class DatabaseOwnership:
    """Keep an advisory lock on one physical connection, outside the session pool."""

    def __init__(self, engine, prefix: str, *, connection_engine=None):
        from sqlalchemy.engine import make_url

        url = make_url(engine.url)
        # Do not split ownership when the same database has multiple host aliases or login users.
        digest = hashlib.sha256(f"{url.database}:{prefix}".encode()).digest()
        self.name = "scheduler-msg:" + digest.hex()[:48]
        self.postgres = url.get_backend_name() == "postgresql"
        self.key = int.from_bytes(digest[:8], "big", signed=True)
        self.engine = connection_engine if connection_engine is not None else bounded_engine(engine)
        self.connection = None
        self.identity = None
        self.held = False

    def acquire(self) -> bool:
        if self.connection is None:
            self.connection = self.engine.connect()
            if self.postgres:
                # This physical session only holds a lock. Avoid retaining an idle transaction.
                self.connection = self.connection.execution_options(isolation_level="AUTOCOMMIT")
                self.identity = self.connection.scalar(text("SELECT pg_backend_pid()"))
            else:
                self.identity = self.connection.scalar(text("SELECT CONNECTION_ID()"))
        if self.held:
            return self.is_owner()
        if self.postgres:
            self.held = self.connection.scalar(text("SELECT pg_try_advisory_lock(CAST(:key AS bigint))"), {"key": self.key})
        else:
            self.held = self.connection.scalar(text("SELECT GET_LOCK(:name, 0)"), {"name": self.name}) == 1
        return self.held

    def is_owner(self) -> bool:
        if not self.held or self.connection is None:
            return False
        try:
            if self.postgres:
                return self.connection.scalar(text(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE locktype = 'advisory' "
                    "AND granted AND pid = pg_backend_pid() AND pid = :owner AND objsubid = 1 "
                    "AND classid::bigint = :high AND objid::bigint = :low)"
                ), {"owner": self.identity, "high": (self.key >> 32) & 0xffffffff, "low": self.key & 0xffffffff})
            owner = self.connection.scalar(text("SELECT IS_USED_LOCK(:name)"), {"name": self.name})
            current = self.connection.scalar(text("SELECT CONNECTION_ID()"))
            return owner == current == self.identity
        except Exception:
            self.held = False
            # Never reconnect this Connection and mistake a new session for its old lock.
            self.connection.invalidate()
            return False

    def close(self) -> None:
        try:
            if self.connection is not None:
                try:
                    if self.held:
                        if self.postgres:
                            self.connection.scalar(text("SELECT pg_advisory_unlock(CAST(:key AS bigint))"), {"key": self.key})
                        else:
                            self.connection.scalar(text("SELECT RELEASE_LOCK(:name)"), {"name": self.name})
                finally:
                    # Advisory locks are not transaction scoped. Never return this socket to a pool.
                    self.connection.close()
        finally:
            self.held = False
            self.connection = None
            self.engine.dispose()


# Compatibility for hosts which supplied the original ownership class.
MySQLOwnership = DatabaseOwnership


def embedded_consumer(settings):
    from confluent_kafka import Consumer

    consumer = Consumer({**consumer_config(settings),
                         "socket.timeout.ms": settings.admin_timeout_seconds * 1000,
                         "session.timeout.ms": 6000})
    consumer.subscribe([f"{settings.topic_prefix}.events"])
    return consumer


def embedded_transport(settings):
    from confluent_kafka import Producer
    from app.workflows.kafka import producer_config

    return KafkaTransport(settings, Producer({**producer_config(settings),
                          "socket.timeout.ms": settings.admin_timeout_seconds * 1000}))


class ProvisionedTransport:
    def __init__(self, session_factory, transport, provisioner, prefix, stop, service_stop=None):
        self.session_factory, self.transport = session_factory, transport
        self.provisioner, self.prefix, self.stop = provisioner, prefix, stop
        self.service_stop = service_stop or stop
        self.failed = False

    def publish(self, topic, key, value):
        try:
            if self.stop.is_set() or self.service_stop.is_set():
                raise RuntimeError("messaging is stopping")
            with self.session_factory() as session:
                validated_outbox_topic(session, topic, value.decode("utf-8"), self.prefix)
            self.provisioner.ensure({topic})
            if self.stop.is_set() or self.service_stop.is_set():
                raise RuntimeError("messaging is stopping")
            self.transport.publish(topic, key, value)
        except Exception:
            self.failed = True
            raise


class EmbeddedMessaging:
    def __init__(self, database, settings, *, ownership_factory=DatabaseOwnership,
                 provisioner_factory=TopicProvisioner, transport_factory=embedded_transport,
                 consumer_factory=embedded_consumer):
        self.database, self.settings = database, settings
        self.ownership_factory = ownership_factory
        self.provisioner_factory, self.transport_factory = provisioner_factory, transport_factory
        self.consumer_factory = consumer_factory
        self._stop = threading.Event()
        self._guard = threading.Lock()
        self._thread = None
        self._runtime_engine = None
        self.session_factory = database.session_factory
        self.instance_id = str(uuid4())
        self._snapshot = {"enabled": settings.messaging_enabled,
                          "state": "starting" if settings.messaging_enabled else "disabled",
                          "owner": False, "error": None, "topics": {"status": "unknown", "count": 0},
                          "broker": {"status": "unknown", "reason": "no live broker probe performed"}}
        self._roles = {}
        self._topics_ready = False
        self._delivery_failed = False

    def health(self) -> dict:
        with self._guard:
            return {**self._snapshot, "topics": dict(self._snapshot["topics"]),
                    "broker": dict(self._snapshot["broker"])}

    def _update(self, **values):
        with self._guard:
            self._snapshot.update(values)

    def _failed(self, reason):
        self._update(state="degraded", error=reason,
                     broker={"status": "offline", "reason": reason})

    def _role(self, name, online):
        with self._guard:
            self._roles[name] = online
            if name == "publisher" and self._delivery_failed:
                self._roles[name] = False
            if (self._topics_ready and self._snapshot["owner"] and not self._stop.is_set()
                    and all(self._roles.get(role) for role in ("publisher", "events"))):
                self._snapshot.update(state="running", error=None,
                                      broker={"status": "online", "reason": "topic metadata request succeeded"})

    def validate_database(self):
        if self.database.engine.dialect.name not in {"postgresql", "mysql"}:
            raise ValueError("embedded messaging requires PostgreSQL or MySQL")
        inspector = inspect(self.database.engine)
        if any(not inspector.has_table(table.name) for table in WORKFLOW_TABLES):
            raise ValueError("initialize workflow schema before enabling embedded messaging")
        require_message_id_schema(self.database.engine)

    def start(self) -> None:
        if not self.settings.messaging_enabled or self._thread is not None:
            return
        self.validate_database()
        if self.database.engine.dialect.name in {"postgresql", "mysql"}:
            self._runtime_engine = bounded_engine(self.database.engine)
            self.session_factory = sessionmaker(bind=self._runtime_engine, autoflush=False, expire_on_commit=False)
        self._thread = threading.Thread(target=self._supervise, name="scheduler-messaging", daemon=False)
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._update(state="stopping")
        self._stop.set()
        # Retain ownership/DB on a stuck loop; callers must not dispose underneath it.
        self._thread.join(timeout=self.shutdown_timeout)
        if self._thread.is_alive():
            raise RuntimeError("embedded messaging did not stop; ownership and database retained")
        self._thread = None
        if self._runtime_engine is not None:
            self._runtime_engine.dispose()
        self._update(state="stopped", owner=False)

    @property
    def shutdown_timeout(self):
        kafka = self.settings.kafka
        return kafka.delivery_timeout_ms / 1000 * 2 + kafka.admin_timeout_seconds * 4 + 120

    def _heartbeat(self, role, online):
        with self.session_factory.begin() as session:
            record_heartbeat(session, role, role, utcnow(), instance_id=self.instance_id,
                             topic_prefix=self.settings.kafka.topic_prefix, online=online)

    def _loop(self, role, epoch_stop):
        kafka = self.settings.kafka
        while not self._stop.is_set() and not epoch_stop.is_set():
            client = None
            try:
                client = self.transport_factory(kafka) if role == "publisher" else self.consumer_factory(kafka)
                if role == "publisher":
                    provisioner = self.provisioner_factory(kafka)
                    wrapper = ProvisionedTransport(self.session_factory, client, provisioner, kafka.topic_prefix,
                                                   epoch_stop, self._stop)
                    worker = OutboxPublisher(self.session_factory, wrapper, kafka.outbox_lease_seconds,
                                             topic_prefix=kafka.topic_prefix)
                else:
                    worker = EventConsumer(self.session_factory, client, kafka.topic_prefix)
                last_heartbeat = 0
                while not self._stop.is_set() and not epoch_stop.is_set():
                    if role == "publisher":
                        wrapper.failed = False
                        sent = worker.publish_batch(utcnow(), limit=1)
                        if wrapper.failed:
                            with self._guard:
                                self._delivery_failed = True
                            raise RuntimeError("publication failed; outbox retained")
                        if sent:
                            with self._guard:
                                self._delivery_failed = False
                    else:
                        worker.process_one()
                    if time.monotonic() - last_heartbeat >= 10:
                        self._heartbeat(role, True)
                        last_heartbeat = time.monotonic()
                    if not epoch_stop.is_set() and not self._stop.is_set():
                        self._role(role, True)
                    if epoch_stop.wait(kafka.poll_interval_seconds):
                        break
            except Exception:
                self._role(role, False)
                self._failed(f"Kafka {role} cycle failed; durable state retained")
            finally:
                if client is not None:
                    try:
                        client.close()
                    except Exception:
                        self._failed(f"Kafka {role} close failed")
            if epoch_stop.wait(kafka.reconnect_interval_seconds):
                break
        try:
            self._heartbeat(role, False)
        except Exception:
            self._failed("worker shutdown heartbeat failed")

    def _supervise(self):
        kafka = self.settings.kafka
        while not self._stop.is_set():
            ownership = None
            epoch_stop = threading.Event()
            loops = []
            try:
                ownership = self.ownership_factory(self.database.engine, kafka.topic_prefix)
                while not self._stop.is_set() and not ownership.acquire():
                    self._update(state="standby", owner=False)
                    self._stop.wait(kafka.reconnect_interval_seconds)
                if self._stop.is_set():
                    break
                self._update(state="starting", owner=True)
                provisioner = self.provisioner_factory(kafka)
                next_reconcile = 0
                while not self._stop.is_set():
                    if not ownership.is_owner():
                        with self._guard:
                            self._topics_ready = False
                        self._failed("messaging ownership lost; draining workers")
                        break
                    if time.monotonic() >= next_reconcile:
                        try:
                            with self.session_factory() as session:
                                topics = required_topics(session, kafka.topic_prefix)
                            provisioner.ensure(topics)
                            with self._guard:
                                self._topics_ready = True
                                self._snapshot["topics"] = {"status": "ready", "count": len(topics)}
                                self._snapshot["broker"] = {"status": "online", "reason": "topic metadata request succeeded"}
                            if not loops:
                                for role in ("publisher", "events"):
                                    loop = threading.Thread(target=self._loop, args=(role, epoch_stop),
                                                            name=f"scheduler-{role}", daemon=False)
                                    loops.append(loop)
                                    loop.start()
                            next_reconcile = time.monotonic() + kafka.reconcile_interval_seconds
                        except Exception:
                            with self._guard:
                                self._topics_ready = False
                                self._snapshot["topics"] = {"status": "unavailable", "count": 0}
                            self._failed("Kafka topic reconciliation failed")
                            next_reconcile = time.monotonic() + kafka.reconnect_interval_seconds
                    self._stop.wait(min(1, kafka.poll_interval_seconds))
            except Exception:
                self._failed("messaging ownership or startup failed")
            finally:
                epoch_stop.set()
                # Never release the lock while a prior owner's workers can still use DB/Kafka.
                for loop in loops:
                    loop.join()
                with self._guard:
                    self._topics_ready = False
                    self._roles.clear()
                if ownership is not None:
                    try:
                        ownership.close()
                    except Exception:
                        self._failed("messaging ownership release failed")
                self._update(owner=False)
            self._stop.wait(kafka.reconnect_interval_seconds)
