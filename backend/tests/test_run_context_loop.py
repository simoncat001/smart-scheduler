import json
from datetime import datetime, timedelta

import pytest

from app.database import Database
from app.schemas import DataPackageCreate
from app.services.closed_loop import ClosedLoopService
from app.services.exceptions import ConflictError
from app.workflows.api import OperationRequest
from app.workflows.engine import WorkflowEngine
from app.workflows.messaging import MessagingService
from app.workflows.operations import OperationService
from app.workflows.models import WorkflowRunContext
from app.workflows.schemas import EventDisposition, WorkflowGraph
from test_compact_protocol import event as compact_event, ingest as compact_ingest, start as compact_start
from test_ellipsometer_test_flow import outputs as compact_outputs
from test_workflow_api import waiting_uploads
from workflow_fixtures import NOW, command_for, event_for, make_execution, material_graph, node_run, outboxes


@pytest.fixture
def database(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'context-loop.db'}")
    database.create_schema()
    yield database
    database.dispose()


@pytest.fixture
def session(database):
    with database.session_factory() as session:
        yield session


def persisted_context(session, run_id):
    row = session.get(WorkflowRunContext, run_id)
    return {**json.loads(row.facts_json), "revision": row.revision}


def frozen_context(session, run_id, node_id):
    return command_for(session, run_id, node_id).payload["execution_context"]["run_context"]


def node_in(context, node_id):
    return next(node for node in context["nodes"] if node["node_id"] == node_id)


def test_full_commands_freeze_owned_node_history_and_leave_typed_inputs_intact(session):
    execution, version = make_execution(session)
    engine = WorkflowEngine(session)
    engine.start(execution, version, NOW)
    run_id = execution.id
    first = frozen_context(session, run_id, "magnetron_sputtering")
    assert first["run_id"] == run_id
    assert node_in(first, "magnetron_sputtering")["status"] == "queued"
    outbox = outboxes(session)[0]
    assert json.loads(outbox.envelope_json)["payload"]["execution_context"]["run_context"] == first

    # Simulate the asynchronous worker finishing the first revision before the event.
    saved = session.get(WorkflowRunContext, run_id)
    saved.summary, saved.summary_revision = "Waiting for deposition", saved.revision
    session.flush()
    messages = MessagingService(session)
    event = event_for(session, run_id, "magnetron_sputtering", {"sample": {"sample_id": "a"}})
    foreign = event.model_copy(update={"gateway_id": "other-gateway", "message_id": "foreign-event"})
    assert messages.ingest(foreign.model_dump_json().encode(), "test", NOW) == EventDisposition.QUARANTINED
    assert persisted_context(session, run_id)["revision"] == first["revision"]
    assert messages.ingest(event.model_dump_json().encode(), "test", NOW) == EventDisposition.APPLIED
    downstream = command_for(session, run_id, "xrd")
    context = downstream.payload["execution_context"]["run_context"]
    assert context["revision"] > first["revision"]
    assert context["summary"] == "Waiting for deposition"
    assert context["summary_revision"] == first["revision"]
    assert node_in(context, "magnetron_sputtering")["status"] == "completed"
    assert downstream.payload["inputs"] == {"sample": {"sample_id": "a"}}
    revision = persisted_context(session, run_id)["revision"]
    assert messages.ingest(event.model_dump_json().encode(), "test", NOW) == EventDisposition.DUPLICATE
    assert persisted_context(session, run_id)["revision"] == revision
    assert frozen_context(session, run_id, "magnetron_sputtering") == first


def test_http_package_link_visible_in_serial_successor_and_retries_isolated(session):
    execution, _ = waiting_uploads(session, duplicate=True, serial=True)
    other, _ = waiting_uploads(session)
    node = node_run(session, execution.id, "xrd")
    payload = DataPackageCreate(
        run_id=execution.id, instrument_code="xrd", component_id="xrd-test", node_run_id=node.id,
        attempt=1, request_id="validated-xrd", validation_status="validated",
        scheduler_observation={"xrd_phase": "bcc"},
    )
    service = ClosedLoopService(session)
    before_other = persisted_context(session, other.id)
    with pytest.raises(ConflictError):
        service.ingest_data_package(payload.model_copy(update={"run_id": other.id}), now=NOW)
    raw = service.ingest_data_package(payload.model_copy(update={
        "request_id": "raw-xrd", "validation_status": "uploaded",
    }), now=NOW).data_package
    partial = persisted_context(session, execution.id)
    assert any(item["id"] == raw.id and item["validation_status"] == "uploaded" for item in partial["packages"])
    assert node_run(session, execution.id, "xrd-second").attempt == 0

    package = service.ingest_data_package(payload, now=NOW).data_package
    successor = command_for(session, execution.id, "xrd-second")
    context = successor.payload["execution_context"]["run_context"]
    linked = next(item for item in context["packages"] if item["id"] == package.id)
    assert linked["node_id"] == "xrd" and linked["attempt"] == 1
    assert linked["validation_status"] == "validated"
    assert successor.payload["inputs"] == {"sample": {"xrd_phase": "bcc"}}
    revision = persisted_context(session, execution.id)["revision"]
    assert service.ingest_data_package(payload, now=NOW).data_package.id == package.id
    assert persisted_context(session, execution.id)["revision"] == revision
    assert persisted_context(session, other.id) == before_other


def test_compact_result_is_traced_into_parser_and_foreign_package_does_not_enter_context(database):
    command = compact_start(database)
    before = command.payload["execution_context"]["run_context"]
    result = compact_outputs(command)
    wrong = {**result["package"], "run_id": "other-run"}
    bad_event = compact_event(command, "completed", outputs={"package": wrong})
    assert compact_ingest(database, {**bad_event, "event_id": "wrong-run"}) == EventDisposition.QUARANTINED
    with database.session_factory() as session:
        assert persisted_context(session, command.run_id)["revision"] == before["revision"]

    completed = compact_event(command, "completed", outputs=result)
    assert compact_ingest(database, completed) == EventDisposition.APPLIED
    assert compact_ingest(database, completed) == EventDisposition.DUPLICATE
    with database.session_factory() as session:
        parser = command_for(session, command.run_id, "parse")
        context = parser.payload["execution_context"]["run_context"]
        assert parser.payload["inputs"] == result
        assert context["package_count"] == 1
        package = context["packages"][0]
        assert (package["id"], package["node_id"], package["attempt"]) == (
            result["package"]["artifact_ref"]["artifact_id"], "experiment", 1,
        )


def test_retry_freezes_reconciled_attempt_and_pause_resume_change_context(session):
    data = material_graph().model_dump(mode="json", by_alias=True)
    data.update(nodes=[dict(data["nodes"][-1], inputs={}, retry_policy={"max_attempts": 2})],
                edges=[], positions={})
    execution, version = make_execution(session, WorkflowGraph.model_validate(data))
    engine = WorkflowEngine(session)
    run = engine.start(execution, version, NOW)
    initial = frozen_context(session, execution.id, "parse")
    engine.pause(execution.id, NOW)
    assert persisted_context(session, execution.id)["status"] == "paused"
    engine.resume(execution.id, NOW)
    assert persisted_context(session, execution.id)["status"] == "running"
    engine.apply_event(event_for(session, execution.id, "parse", kind="node.started"), NOW)
    progress = event_for(session, execution.id, "parse", kind="node.progress", payload={"progress": 40})
    assert engine.apply_event(progress, NOW) == EventDisposition.APPLIED
    engine.expire(NOW + timedelta(days=1))
    attention = persisted_context(session, execution.id)
    assert attention["status"] == "needs_attention"
    assert node_in(attention, "parse")["progress"] == 40
    node = node_run(session, execution.id, "parse")
    OperationService(session).apply(node.id, OperationRequest(
        action="retry", attempt=1, request_id="retry", actor="operator", reason="checked",
    ), NOW + timedelta(days=1))
    context = frozen_context(session, execution.id, "parse")
    assert context["revision"] > attention["revision"] > initial["revision"]
    assert context["status"] == run.status == "running"
    retried = node_in(context, "parse")
    assert (retried["attempt"], retried["status"]) == (2, "queued")
    assert "progress" not in retried
    assert engine.apply_event(progress, NOW) == EventDisposition.QUARANTINED
    engine.apply_event(event_for(session, execution.id, "parse", {"result": {"value": 13}}), NOW)
    assert persisted_context(session, execution.id)["status"] == "completed"


def test_compact_progress_persists_only_the_latest_owned_numeric_report(database):
    command = compact_start(database)
    assert compact_ingest(database, compact_event(command, "started")) == EventDisposition.APPLIED
    first = compact_event(command, "progress", progress=0.25, note="private process note")
    assert compact_ingest(database, first) == EventDisposition.APPLIED
    assert compact_ingest(database, first) == EventDisposition.DUPLICATE
    later = datetime.fromisoformat(first["occurred_at"]) + timedelta(seconds=5)
    latest = {**first, "event_id": "second", "progress": 0.75, "occurred_at": later.isoformat()}
    assert compact_ingest(database, latest) == EventDisposition.APPLIED
    with database.session_factory() as session:
        current = persisted_context(session, command.run_id)
        assert node_in(current, "experiment")["progress"] == 0.75
        assert "private process note" not in json.dumps(current)
    assert compact_ingest(database, {**first, "event_id": "delayed"}) == EventDisposition.APPLIED
    assert compact_ingest(database, {**latest, "event_id": "foreign", "gateway_id": "other"}) == EventDisposition.QUARANTINED
    for index, unsupported in enumerate(("private text", True, {"step": 9})):
        assert compact_ingest(database, {**latest, "event_id": f"opaque-{index}", "progress": unsupported}) == EventDisposition.APPLIED
    with database.session_factory() as session:
        assert persisted_context(session, command.run_id) == current
    completed = compact_event(command, "completed", outputs=compact_outputs(command))
    assert compact_ingest(database, completed) == EventDisposition.APPLIED
    with database.session_factory() as session:
        frozen = frozen_context(session, command.run_id, "parse")
        assert node_in(frozen, "experiment")["progress"] == 0.75
