"""Run the database contract against a caller-provisioned isolated PostgreSQL database."""
import json
import os
from uuid import uuid4

import pytest
from sqlalchemy import inspect, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from app.database import Database
from app.models import Execution, utcnow
from app.workflows.embedded import DatabaseOwnership
from app.workflows.initialize import initialize_workflows
from app.workflows.messaging import MessagingService
from app.workflows.models import MessageInbox, WorkflowDefinition, require_message_id_schema


def test_postgresql_inbox_uses_byte_exact_identity():
    assert "BYTEA" in str(CreateTable(MessageInbox.__table__).compile(dialect=postgresql.dialect()))


@pytest.fixture
def db():
    url = os.getenv("SMART_SCHEDULER_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("dedicated PostgreSQL test URL not supplied")
    database = Database(url)
    assert database.engine.dialect.name == "postgresql"
    database.create_schema()
    try:
        yield database
    finally:
        database.dispose()


def test_postgresql_idempotency_and_exclusive_ownership(db):
    initialize_workflows(db)
    initialize_workflows(db)
    require_message_id_schema(db.engine)
    assert inspect(db.engine).has_table("workflow_message_inbox")
    with db.session_factory.begin() as session:
        assert session.scalar(select(WorkflowDefinition).where(WorkflowDefinition.name == "Materials workflow template"))
        service = MessagingService(session)
        suffix = str(uuid4())
        for identity in ("Aa", "aa", "Ää", "Aa "):
            assert service._reserve("pg-test", suffix + identity, "0"*64, "{}", utcnow())[1]
            assert not service._reserve("pg-test", suffix + identity, "0"*64, "{}", utcnow())[1]
    prefix = "test-" + str(uuid4())
    first, second = DatabaseOwnership(db.engine, prefix), DatabaseOwnership(db.engine, prefix)
    try:
        assert first.acquire() and first.is_owner()
        assert not second.acquire()
        first.close()
        assert second.acquire() and second.is_owner()
    finally:
        first.close()
        second.close()


def test_postgresql_workflow_dispatch_dedup_job_and_outbox(db):
    from app.workflows.engine import WorkflowEngine
    from app.workflows.executors import ExecutorService
    from app.workflows.list_deletion import is_deleted
    from app.workflows.messaging import OutboxPublisher
    from app.workflows.runs import workflow_summaries
    from app.workflows.schemas import EventDisposition
    from workflow_fixtures import NOW, command_for, event_for, make_execution, node_run

    prefix = "test-" + uuid4().hex
    with db.session_factory.begin() as session:
        execution, version = make_execution(session)
        WorkflowEngine(session, prefix).start(execution, version, NOW)
        command = command_for(session, execution.id, "magnetron_sputtering")
        jobs = ExecutorService(session, role="simulator", simulator_enabled=True, topic_prefix=prefix)
        assert jobs.accept(command, command.gateway_id, NOW).id == jobs.accept(command, command.gateway_id, NOW).id
        assert not is_deleted(session, "run", execution.id, current=True)
        assert not is_deleted(session, "run", execution.id, current=True)
        event = event_for(session, execution.id, "magnetron_sputtering", {"sample": {"ready": True}})
        service = MessagingService(session, prefix)
        assert service.ingest(event.model_dump_json().encode(), "pg-test", NOW) == EventDisposition.APPLIED
        assert service.ingest(event.model_dump_json().encode(), "pg-test", NOW) == EventDisposition.DUPLICATE
        assert node_run(session, execution.id, "xrd").status == "queued"
        assert workflow_summaries(session, [session.get(WorkflowDefinition, version.definition_id)])[0]["node_count"]
    claimed = OutboxPublisher(db.session_factory, transport=None, topic_prefix=prefix)._claim(NOW)
    assert claimed and claimed[2].startswith(prefix + ".")


def test_postgresql_new_round_does_not_lock_completed_executions(db):
    from app.workflows.definitions import DefinitionService
    from app.workflows.scheduling import WorkflowSchedulingService
    from workflow_fixtures import NOW, make_execution

    with db.session_factory.begin() as session:
        previous, version = make_execution(session)
        previous.status = "success"
        DefinitionService(session).bind(previous.schedule_id, version.id)

    with db.session_factory() as session:
        run = WorkflowSchedulingService(session).trigger(previous.schedule_id, NOW)
        current = session.get(Execution, run.execution_id)
        assert json.loads(current.dispatch_payload)["experiment_round_index"] == 2
        # The dispatch transaction is still open. History must remain independently lockable.
        with db.session_factory() as other:
            assert other.scalar(select(Execution.id).where(
                Execution.id == previous.id
            ).with_for_update(nowait=True)) == previous.id


def test_concurrent_postgresql_reservations_share_one_inbox_row(db):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    start = Barrier(2)
    event_id = str(uuid4())

    def reserve():
        with db.session_factory.begin() as session:
            start.wait(timeout=5)
            row, fresh = MessagingService(session)._reserve("race", event_id, "0" * 64, "{}", utcnow())
            return row.id, fresh

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(reserve) for _ in range(2)]
        results = [future.result(timeout=10) for future in futures]
    assert results[0][0] == results[1][0]
    assert sorted(fresh for _, fresh in results) == [False, True]
