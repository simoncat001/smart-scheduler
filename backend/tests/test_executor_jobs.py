from datetime import timedelta
import importlib
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.config import Settings
from app.database import Database
from app.models import Execution
from app.services.exceptions import ConflictError
from app.workflows.engine import WorkflowEngine
from app.workflows.models import ExecutorJob, MessageInbox
from app.workflows.schemas import MessageEnvelope, WorkflowGraph
from workflow_fixtures import NOW, command_for, event_for, make_execution, material_graph, node_run, outboxes


@pytest.fixture()
def database(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'executors.db'}")
    database.create_schema()
    yield database
    database.dispose()


@pytest.fixture()
def session(database):
    with database.session_factory() as session:
        yield session


def executor(session, role="parser", **kwargs):
    return importlib.import_module("app.workflows.executors").ExecutorService(session, role=role, **kwargs)


def parser_graph():
    port = {"schema": {"type": "object", "minProperties": 1}}
    return WorkflowGraph.model_validate({"nodes": [{"id": "parse", "type": "data_parse", "label": "Parse",
        "config": {"parser_id": "manage_db"}, "executor": {"kind": "compute", "gateway_id": "parser-worker", "adapter_id": "manage_db"},
        "inputs": {"package": port}, "outputs": {"result": port},
        "input_values": {"package": {"instrument_code": "xrd", "manage_db_record_id": "approved-1"}}}], "edges": []})


def seed(session, graph):
    execution, version = make_execution(session, graph)
    execution.dispatch_payload = json.dumps({"workflow_version_id": version.id, "source_value": 13,
                                            "sample_id": "sample-1", "experiment_batch_id": "batch-1"})
    WorkflowEngine(session).start(execution, version, NOW)
    session.commit()
    return execution, command_for(session, execution.id, graph.nodes[0].id)


def cancel(command, *, message_id=None):
    return command.model_copy(update={"message_id": message_id or str(uuid4()), "message_type": "command.cancel",
        "payload": {"reason": "operator stop", "require_cancellation_tombstone": True}})


def emitted(session, kind):
    return [MessageEnvelope.model_validate_json(row.envelope_json) for row in outboxes(session)
            if json.loads(row.envelope_json).get("message_type") == kind]


def test_acceptance_and_ack_are_durable_and_duplicate_execute_creates_no_second_job(session, database):
    _, command = seed(session, parser_graph())
    service = executor(session)
    job = service.accept(command, "parser-worker", NOW)
    with database.session_factory() as fresh:
        assert not list(fresh.scalars(select(ExecutorJob)))
    assert job.status == "accepted"
    assert service.accept(command, "parser-worker", NOW).id == job.id
    assert len(emitted(session, "node.accepted")) == 1
    session.commit()
    with database.session_factory() as fresh:
        assert fresh.get(ExecutorJob, job.id).status == "accepted"
        assert len(emitted(fresh, "node.accepted")) == 1


def test_conflicting_duplicate_and_wrong_executor_are_rejected(session):
    _, command = seed(session, parser_graph())
    service = executor(session)
    job = service.accept(command, "parser-worker", NOW)
    changed = command.model_copy(update={"payload": {**command.payload, "inputs": {"forged": 1}}})
    with pytest.raises(ConflictError):
        service.accept(changed, "parser-worker", NOW)
    with pytest.raises(ConflictError):
        service.accept(command, "other-parser", NOW)
    assert len(list(session.scalars(select(ExecutorJob)))) == 1
    assert job.status == "accepted"


def test_worker_validates_pinned_command_inputs_and_output_schemas(session):
    _, command = seed(session, parser_graph())
    assert command.payload["output_ports"]["result"]["schema"]["type"] == "object"
    service = executor(session)
    job = service.accept(command, "parser-worker", NOW)
    claim = service.claim("parser-worker", NOW)
    with pytest.raises(ConflictError, match="outputs"):
        service.finish(job.id, {"result": {}}, NOW, lease_owner=claim.lease_owner)
    assert not emitted(session, "node.completed")


def test_finish_stores_result_and_outbox_atomically_and_lost_publication_never_reexecutes(session):
    _, command = seed(session, parser_graph())
    service = executor(session)
    job = service.accept(command, "parser-worker", NOW)
    claim = service.claim("parser-worker", NOW)
    service.finish(job.id, {"result": {"value": 13}}, NOW, lease_owner=claim.lease_owner)
    assert job.status == "completed"
    assert json.loads(job.outputs_json)["result"]["value"] == 13
    assert len(emitted(session, "node.completed")) == 1
    assert service.claim("parser-worker", NOW) is None
    assert service.accept(command, "parser-worker", NOW).status == "completed"
    assert len(emitted(session, "node.completed")) == 1


def test_stale_compute_claim_recovers_same_job_but_old_owner_cannot_finish(session):
    _, command = seed(session, parser_graph())
    service = executor(session, lease_seconds=10)
    job = service.accept(command, "parser-worker", NOW)
    first = service.claim("parser-worker", NOW)
    owner = first.lease_owner
    second = service.claim("parser-worker", NOW + timedelta(seconds=11))
    assert second.id == job.id and second.command_id == command.command_id
    assert second.lease_owner != owner
    with pytest.raises(ConflictError, match="lease"):
        service.finish(job.id, {"result": {"value": 12}}, NOW + timedelta(seconds=11), lease_owner=owner)
    service.finish(job.id, {"result": {"value": 13}}, NOW + timedelta(seconds=11), lease_owner=second.lease_owner)
    assert len(emitted(session, "node.completed")) == 1


def test_live_lease_can_renew_but_expired_or_wrong_owner_cannot(session):
    _, command = seed(session, parser_graph())
    service = executor(session, lease_seconds=10)
    service.accept(command, "parser-worker", NOW)
    job = service.claim("parser-worker", NOW)
    owner = job.lease_owner
    assert service.renew(job.id, owner, NOW + timedelta(seconds=5))
    assert job.leased_until == NOW + timedelta(seconds=15)
    assert not service.renew(job.id, str(uuid4()), NOW + timedelta(seconds=6))
    assert not service.renew(job.id, owner, NOW + timedelta(seconds=16))


def test_expired_commands_never_create_executable_job(session):
    _, command = seed(session, parser_graph())
    with pytest.raises(ConflictError, match="expired"):
        executor(session).accept(command, "parser-worker", NOW + timedelta(days=1))
    assert not list(session.scalars(select(ExecutorJob)))


def test_cancel_before_execute_persists_tombstone_across_restart(session, database):
    _, command = seed(session, parser_graph())
    job = executor(session).accept(cancel(command), "parser-worker", NOW)
    assert job.status == "cancelled"
    assert len(emitted(session, "node.cancelled")) == 1
    session.commit()
    with database.session_factory() as restarted:
        service = executor(restarted)
        assert service.accept(command, "parser-worker", NOW).status == "cancelled"
        assert service.claim("parser-worker", NOW) is None
        assert not emitted(restarted, "node.accepted")


def test_cancel_running_compute_fences_late_finish_and_duplicate_cancel(session):
    _, command = seed(session, parser_graph())
    service = executor(session)
    job = service.accept(command, "parser-worker", NOW)
    owner = service.claim("parser-worker", NOW).lease_owner
    cancellation = cancel(command)
    assert service.accept(cancellation, "parser-worker", NOW).status == "cancelled"
    assert service.accept(cancellation, "parser-worker", NOW).status == "cancelled"
    with pytest.raises(ConflictError):
        service.finish(job.id, {"result": {"value": 13}}, NOW, lease_owner=owner)
    assert len(emitted(session, "node.cancelled")) == 1
    assert not emitted(session, "node.completed")


def test_conflicting_cancel_owner_cannot_poison_other_command(session):
    _, command = seed(session, parser_graph())
    service = executor(session)
    job = service.accept(command, "parser-worker", NOW)
    with pytest.raises(ConflictError):
        service.accept(cancel(command).model_copy(update={"run_id": str(uuid4())}), "parser-worker", NOW)
    assert job.status == "accepted"


def test_simulator_rejects_real_adapter_and_requires_explicit_enablement(session):
    graph = material_graph()
    _, command = seed(session, graph)
    with pytest.raises(ConflictError, match="simulator"):
        executor(session, "simulator").accept(command, "device-gateway", NOW)
    unsafe = command.model_copy(update={"adapter_id": "kafka_gateway"})
    with pytest.raises(ConflictError):
        executor(session, "simulator", simulator_enabled=True).accept(unsafe, "device-gateway", NOW)
    assert not list(session.scalars(select(ExecutorJob)))


def test_device_simulator_running_crash_is_attention_not_automatic_replay(session):
    _, command = seed(session, material_graph())
    service = executor(session, "simulator", simulator_enabled=True, lease_seconds=10)
    job = service.accept(command, "device-gateway", NOW)
    service.claim("device-gateway", NOW)
    assert service.claim("device-gateway", NOW + timedelta(seconds=11)) is None
    assert job.status == "needs_attention"
    assert len(emitted(session, "node.needs_attention")) == 1
    engine = WorkflowEngine(session)
    engine.apply_event(emitted(session, "node.needs_attention")[0], NOW)
    assert node_run(session, command.run_id, command.node_id).status == "needs_attention"


def test_executor_job_effects_roll_back_with_ack(session, database):
    _, command = seed(session, parser_graph())
    executor(session).accept(command, "parser-worker", NOW)
    session.rollback()
    with database.session_factory() as fresh:
        assert not list(fresh.scalars(select(ExecutorJob)))
        assert not emitted(fresh, "node.accepted")


def test_parser_context_is_pinned_to_source_not_later_round(session):
    module = importlib.import_module("app.workflows.adapters")
    execution, command = seed(session, parser_graph())
    later = Execution(schedule_id=execution.schedule_id, scheduled_for=NOW, dispatched_at=NOW,
                      dispatch_payload='{"source_value":999}')
    session.add(later)
    session.flush()
    context = module.ExecutionContext.from_command(command)
    assert context.execution_id == execution.id
    assert context.execution_payload["source_value"] == 13
    assert context.node_run_id == command.node_run_id
    assert command.payload["config"]["parser_id"] == "manage_db"


def test_simulator_durable_jobs_and_events_advance_parallel_graph_without_physical_device(session):
    adapters = importlib.import_module("app.workflows.adapters")
    execution, prep = seed(session, material_graph())
    service = executor(session, "simulator", simulator_enabled=True)
    registry = adapters.AdapterRegistry(Settings(), simulator_enabled=True)
    def execute(command):
        job = service.accept(command, "device-gateway", NOW)
        claim = service.claim("device-gateway", NOW)
        context = adapters.ExecutionContext.from_command(command)
        outputs = registry.execute(command, context)
        service.finish(job.id, outputs, NOW, lease_owner=claim.lease_owner)
        completion = next(item for item in emitted(session, "node.completed") if item.command_id == command.command_id)
        WorkflowEngine(session).apply_event(completion, NOW)
    execute(prep)
    for code in ("xrd", "eds", "nanoindentation"):
        execute(command_for(session, execution.id, code))
    xrd = json.loads(node_run(session, execution.id, "xrd").outputs_json)["result"]
    assert xrd["simulated"] is True
    parse = command_for(session, execution.id, "parse")
    assert parse.payload["inputs"] == {"package": xrd}
    completion = event_for(session, execution.id, "parse", {"result": {"parsed": True}})
    assert WorkflowEngine(session).apply_event(completion, NOW).value == "applied"
    assert execution.status == "success"


def test_command_consumer_commits_job_before_offset_and_retries_same_message(database, session):
    module = importlib.import_module("app.workflows.executors")
    _, command = seed(session, parser_graph())
    observed = []
    message = SimpleNamespace(value=lambda: command.model_dump_json().encode(), error=lambda: None,
        topic=lambda: "scheduler.parse.commands", partition=lambda: 0, offset=lambda: 1)
    class Consumer:
        polls = 0
        commits = 0
        def poll(self, _timeout):
            self.polls += 1
            return message
        def commit(self, **kwargs):
            with database.session_factory() as fresh:
                observed.append(len(list(fresh.scalars(select(ExecutorJob)))))
            self.commits += 1
            if self.commits == 1:
                raise RuntimeError("lost offset response")
    consumer = Consumer()
    receiver = module.CommandConsumer(database.session_factory, consumer, role="parser", executor_id="parser-worker", clock=lambda: NOW)
    with pytest.raises(RuntimeError):
        receiver.process_one()
    assert receiver.process_one()
    assert consumer.polls == 1 and observed == [1, 1]
    assert len(emitted(session, "node.accepted")) == 1


def test_command_consumer_does_not_ack_database_failure(database, session, monkeypatch):
    module = importlib.import_module("app.workflows.executors")
    _, command = seed(session, parser_graph())
    message = SimpleNamespace(value=lambda: command.model_dump_json().encode(), error=lambda: None,
        topic=lambda: "scheduler.parse.commands", partition=lambda: 0, offset=lambda: 1)
    consumer = SimpleNamespace(poll=lambda _: message, commit=lambda **_: pytest.fail("acknowledged database failure"))
    monkeypatch.setattr(module.ExecutorService, "ingest", lambda *_: (_ for _ in ()).throw(RuntimeError("database failure")))
    receiver = module.CommandConsumer(database.session_factory, consumer, role="parser", executor_id="parser-worker", clock=lambda: NOW)
    with pytest.raises(RuntimeError):
        receiver.process_one()


def test_poison_command_is_quarantined_without_processing_inbox_leak(session):
    _, command = seed(session, parser_graph())
    service = executor(session)
    service.accept(command, "parser-worker", NOW)
    forged = command.model_copy(update={"message_id": str(uuid4()), "run_id": str(uuid4())})
    assert service.ingest(forged.model_dump_json().encode(), "parser-worker", "test", NOW) == "quarantined"
    session.flush()
    assert not list(session.scalars(select(MessageInbox).where(MessageInbox.status == "processing")))
    assert len(list(session.scalars(select(ExecutorJob)))) == 1


def test_runner_executes_outside_db_transaction_and_only_event_handler_changes_nodes(database, session):
    module = importlib.import_module("app.workflows.executors")
    execution, command = seed(session, parser_graph())
    executor(session).accept(command, "parser-worker", NOW)
    session.commit()
    class Adapter:
        def execute(self, incoming, context):
            with database.session_factory() as other:
                job = other.scalar(select(ExecutorJob).where(ExecutorJob.command_id == incoming.command_id))
                assert job.status == "running"  # Claim is already committed.
            assert context.execution_id == execution.id
            return {"result": {"value": 13}}
    runner = module.ExecutorRunner(database.session_factory, Adapter(), role="parser", executor_id="parser-worker", clock=lambda: NOW)
    assert runner.execute_one()
    session.expire_all()
    assert node_run(session, execution.id, "parse").status == "queued"
    event = emitted(session, "node.completed")[0]
    WorkflowEngine(session).apply_event(event, NOW)
    assert execution.status == "success"


def test_parser_adapter_uses_only_approved_command_reference(session, monkeypatch):
    from app.workflows.adapters import AdapterRegistry, ExecutionContext

    execution, command = seed(session, parser_graph())
    def prepare(payload, **kwargs):
        assert payload.run_id == execution.id
        assert payload.manage_db_record_id == "approved-1"
        assert payload.sample_id == "sample-1"
        assert kwargs["experiment_batch_id"] == "batch-1"
        return {}, {"xrd_phase": "bcc"}, None
    monkeypatch.setattr("app.services.data_packages.prepare_data_package", prepare)
    assert AdapterRegistry(Settings()).execute(command, ExecutionContext.from_command(command)) == {"result": {"xrd_phase": "bcc"}}


def test_worker_cli_requires_identity_and_simulator_opt_in(monkeypatch, capsys):
    import app.workflows.worker as worker
    monkeypatch.setattr("app.config.get_settings", lambda: Settings(database_url="sqlite:///:memory:"))
    assert worker.main(["parser", "--once"]) == 1
    assert "executor" in capsys.readouterr().err.lower()
    assert worker.main(["simulator", "--executor-id", "device-gateway", "--once"]) == 1
    assert "simulator" in capsys.readouterr().err.lower()
    with pytest.raises(SystemExit) as error:
        worker.main(["model", "--once"])
    assert error.value.code == 2


def test_worker_heartbeat_health_reports_freshness_not_broker_success(session, database):
    module = importlib.import_module("app.workflows.heartbeats")
    module.record_heartbeat(session, "parser", "parser-worker", NOW)
    session.commit()
    health = module.worker_health(session, NOW + timedelta(seconds=10))
    assert health["parser"]["status"] == "online"
    assert module.worker_health(session, NOW + timedelta(minutes=5))["parser"]["status"] == "offline"
    assert health["publisher"]["status"] == "unknown"


def test_long_computation_does_not_block_cancel_acceptance(database, session):
    from threading import Event
    from app.workflows.executors import CommandConsumer, ExecutorRunner

    execution, command = seed(session, parser_graph())
    executor(session).accept(command, "parser-worker", NOW)
    session.commit()
    entered, release = Event(), Event()
    class Adapter:
        def execute(self, *_):
            entered.set()
            assert release.wait(5)
            return {"result": {"value": 13}}
    runner = ExecutorRunner(database.session_factory, Adapter(), role="parser", executor_id="parser-worker", clock=lambda: NOW)
    runner.start(0.01)
    try:
        assert entered.wait(5)
        message = SimpleNamespace(value=lambda: cancel(command).model_dump_json().encode(), error=lambda: None,
            topic=lambda: "scheduler.parse.commands", partition=lambda: 0, offset=lambda: 2)
        committed = []
        consumer = SimpleNamespace(poll=lambda _: message, commit=lambda **_: committed.append(True))
        assert CommandConsumer(database.session_factory, consumer, role="parser", executor_id="parser-worker", clock=lambda: NOW).process_one()
        with database.session_factory() as fresh:
            assert fresh.scalar(select(ExecutorJob)).status == "cancelled"
        assert committed
    finally:
        release.set()
        runner.stop()
    session.expire_all()
    assert not emitted(session, "node.completed")


def test_claim_cannot_cross_domain_roles_with_same_executor_id(session):
    _, command = seed(session, material_graph())
    executor(session, "simulator", simulator_enabled=True).accept(command, "device-gateway", NOW)
    with pytest.raises(ConflictError, match="role"):
        executor(session, "parser").claim("device-gateway", NOW)
    assert not emitted(session, "node.started")


@pytest.mark.parametrize("status", [[], {}, True])
def test_non_string_opaque_status_is_handled_and_offset_can_commit(session, database, status):
    from app.workflows.messaging import EventConsumer

    execution, _ = seed(session, parser_graph())
    result = event_for(session, execution.id, "parse", {"result": {"status": status}})
    message = SimpleNamespace(value=lambda: result.model_dump_json().encode(), error=lambda: None,
        topic=lambda: "scheduler.events", partition=lambda: 0, offset=lambda: 1)
    committed = []
    consumer = SimpleNamespace(poll=lambda _: message, commit=lambda **_: committed.append(True))
    assert EventConsumer(database.session_factory, consumer, clock=lambda: NOW).process_one()
    assert committed == [True]
    session.expire_all()
    assert execution.status == "success"


def test_successful_adapter_output_survives_transient_result_commit_failure(session, database):
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError
    from app.workflows.executors import ExecutorRunner

    _, command = seed(session, parser_graph())
    executor(session).accept(command, "parser-worker", NOW)
    session.commit()
    calls, failed = [], []
    class Adapter:
        def execute(self, *_):
            calls.append(True)
            return {"result": {"value": 13}}
    def before_commit(current):
        if current.get_bind() is not database.engine or failed:
            return
        row = current.scalar(select(ExecutorJob).where(ExecutorJob.command_id == command.command_id))
        if row is not None and row.status == "completed":
            failed.append(True)
            raise OperationalError("commit", {}, RuntimeError("temporary connection failure"))
    event.listen(database.session_factory.class_, "before_commit", before_commit)
    try:
        runner = ExecutorRunner(database.session_factory, Adapter(), role="parser", executor_id="parser-worker", clock=lambda: NOW)
        assert runner.execute_one()
    finally:
        event.remove(database.session_factory.class_, "before_commit", before_commit)
    session.expire_all()
    job = session.scalar(select(ExecutorJob))
    assert job.status == "completed"
    assert failed == [True]
    assert json.loads(job.outputs_json) == {"result": {"value": 13}}
    assert len(calls) == 1
    assert len(emitted(session, "node.completed")) == 1
    assert not emitted(session, "node.failed")
