from datetime import timedelta
import json

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import select, func

from app.database import Database
from app.models import Schedule, Execution
from app.workflows.api import build_workflow_router
from app.workflows.engine import WorkflowEngine
from app.workflows.schemas import WorkflowGraph, EventDisposition
from app.workflows.models import WorkflowRun, MessageOutbox, WorkflowDefinition
from app.workflows.messaging import MessagingService
from app.workflows.protocol import event_payload
from workflow_fixtures import NOW, command_for, node_run, outboxes


@pytest.fixture
def database(tmp_path):
    db = Database(f"sqlite:///{tmp_path / 'ellipsometer-test.db'}")
    db.create_schema()
    yield db
    db.dispose()


@pytest.fixture
def session(database):
    with database.session_factory() as session:
        yield session


@pytest.fixture
def client(database):
    def sessions():
        with database.session_factory() as session:
            yield session
    app = FastAPI()
    app.include_router(build_workflow_router(sessions, topic_prefix="test"))
    with TestClient(app) as client:
        yield client


def start(session, request_id="test-once"):
    from app.workflows.ellipsometer_test import EllipsometerTestService
    return EllipsometerTestService(session, "test").start(request_id, "ellipsometer-01", "ellipsometer-parser-01", NOW)


def outputs(command):
    context = command.payload["execution_context"]
    value = {"run_id": command.run_id, "sample_id": context["sample_id"],
             "experiment_batch_id": context["experiment_batch_id"], "instrument_code": "ellipsometer",
             "metadata": {"simulated": True}}
    if command.node_id == "experiment":
        value["artifact_ref"] = {"artifact_id": "simulated-ellipsometer-package"}
        return {"package": value}
    value["source_artifact_id"] = command.payload["inputs"]["package"]["artifact_ref"]["artifact_id"]
    value["parsed_data"] = {"simulated": True, "fixture_record_count": 2}
    return {"result": value}


def receive(session, command, kind, now=NOW, body=None):
    event = command.model_copy(update={"message_id": f"test:{command.command_id}:{kind}", "message_type": kind,
        "expires_at": None, "payload": event_payload(command, kind, body or {})})
    return MessagingService(session, "test").ingest(event.model_dump_json().encode(), "mock-executor", now)


def test_fixed_graph_is_two_external_nodes_and_get_has_no_side_effect(client, session):
    response = client.get("/api/v1/test-flows/ellipsometer")
    assert response.status_code == 200
    graph = WorkflowGraph.model_validate(response.json()["graph"])
    assert [node.id for node in graph.nodes] == ["experiment", "parse"]
    assert all(node.completion_policy == "collection" for node in graph.nodes)
    assert all(node.executor.adapter_id == "kafka_gateway" for node in graph.nodes)
    assert graph.nodes[1].config["parser_id"] == "ellipsometer"
    assert graph.nodes[0].config["instrument_code"] == "ellipsometer"
    assert graph.decision_node_id is None
    assert session.scalar(select(func.count()).select_from(Execution)) == 0
    assert session.scalar(select(func.count()).select_from(WorkflowDefinition)) == 0


def test_http_start_is_idempotent_and_conflicting_gateway_is_rejected(client, session):
    body = {"request_id": "browser-click-1", "experiment_gateway": "ellipsometer-01", "parser_gateway": "ellipsometer-parser-01"}
    first = client.post("/api/v1/test-flows/ellipsometer/runs", json=body)
    assert first.status_code == 201
    repeated = client.post("/api/v1/test-flows/ellipsometer/runs", json=body)
    assert repeated.status_code == 201
    assert first.json()["run_id"] == repeated.json()["run_id"]
    assert session.scalar(select(func.count()).select_from(Execution)) == 1
    assert session.scalar(select(func.count()).select_from(Schedule)) == 1
    assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 1
    assert client.post("/api/v1/test-flows/ellipsometer/runs", json={**body, "parser_gateway": "foreign"}).status_code == 409
    assert client.post("/api/v1/test-flows/ellipsometer/runs", json={**body, "request_id": " "}).status_code == 422


def test_run_freezes_edited_names_parameters_and_config_from_current_graph(client, session):
    graph = client.get("/api/v1/test-flows/ellipsometer").json()["graph"]
    graph["nodes"][0]["label"] = "本轮角度扫描"
    graph["nodes"][0]["runtime_params"] = {"angle": 73, "enabled": False}
    graph["nodes"][0]["config"]["component_id"] = "ellipsometer-custom"
    graph["nodes"][0]["timeouts"]["execution_seconds"] = 7200
    graph["nodes"][1]["label"] = "本轮数据解析"
    graph["nodes"][1]["runtime_params"] = {"method": "fit-new"}
    body = {"request_id": "edited-current-flow", "graph": graph}
    response = client.post("/api/v1/test-flows/ellipsometer/runs", json=body)
    assert response.status_code == 201, response.text
    result = response.json()
    frozen = result["runtime"]["graph"]
    assert frozen["nodes"][0]["label"] == "本轮角度扫描"
    assert frozen["nodes"][0]["runtime_params"] == {"angle": 73, "enabled": False}
    assert frozen["nodes"][1]["label"] == "本轮数据解析"
    command = command_for(session, result["run_id"], "experiment")
    assert command.payload["runtime_params"] == {"angle": 73, "enabled": False}
    assert command.payload["config"]["component_id"] == "ellipsometer-custom"
    assert command.payload["timeouts"]["execution_seconds"] == 7200
    assert client.post("/api/v1/test-flows/ellipsometer/runs", json=body).json()["run_id"] == result["run_id"]
    receive(session, command, "node.completed", body={"outputs": outputs(command)})
    parser = command_for(session, result["run_id"], "parse")
    assert parser.payload["runtime_params"] == {"method": "fit-new"}
    session.commit()
    graph["nodes"][0]["label"] = "随后编辑的名称"
    graph["nodes"][0]["runtime_params"]["angle"] = 90
    assert client.post("/api/v1/test-flows/ellipsometer/runs", json=body).status_code == 409
    runtime = client.get(f"/api/v1/executions/{result['run_id']}/workflow").json()
    assert runtime["graph"]["nodes"][0]["label"] == "本轮角度扫描"
    assert command.payload["runtime_params"]["angle"] == 73


@pytest.mark.parametrize("change", ["instrument", "parser", "edge", "adapter"])
def test_current_graph_run_still_rejects_altered_test_contract(client, session, change):
    graph = client.get("/api/v1/test-flows/ellipsometer").json()["graph"]
    if change == "instrument": graph["nodes"][0]["config"]["instrument_code"] = "xrd"
    if change == "parser": graph["nodes"][1]["config"]["parser_id"] = "manage_db"
    if change == "edge": graph["edges"] = []
    if change == "adapter": graph["nodes"][0]["executor"]["adapter_id"] = "simulator"
    response = client.post("/api/v1/test-flows/ellipsometer/runs", json={"request_id": "invalid-current-graph", "graph": graph})
    assert response.status_code == 400
    assert session.scalar(select(func.count()).select_from(Execution)) == 0


def test_concurrent_start_requests_share_one_run(client, session):
    from concurrent.futures import ThreadPoolExecutor

    body = {"request_id": "concurrent-browser-click", "experiment_gateway": "ellipsometer-01", "parser_gateway": "ellipsometer-parser-01"}
    with ThreadPoolExecutor(max_workers=2) as workers:
        requests = [workers.submit(client.post, "/api/v1/test-flows/ellipsometer/runs", json=body) for _ in range(2)]
        replies = [request.result() for request in requests]
    assert all(reply.status_code == 201 for reply in replies)
    assert replies[0].json()["run_id"] == replies[1].json()["run_id"]
    assert session.scalar(select(func.count()).select_from(Execution)) == 1
    assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 1


def test_chain_updates_each_collection_status_and_finishes_once_without_future_tick(session):
    result = start(session)
    run_id = result["run_id"]
    for node_id, topic in [("experiment", "test.commands.ellipsometer-01"), ("parse", "test.commands.ellipsometer-parser-01")]:
        command = command_for(session, run_id, node_id)
        assert command.payload["operation"] == ("experiment.execute" if node_id == "experiment" else "data.parse")
        assert next(row for row in outboxes(session) if row.message_id == command.command_id).topic == topic
        for kind, state in [("node.accepted", "accepted"), ("node.started", "running"), ("node.collecting", "collecting")]:
            assert receive(session, command, kind) == EventDisposition.APPLIED
            assert node_run(session, run_id, node_id).status == state
        if node_id == "experiment":
            assert node_run(session, run_id, "parse").status == "waiting_dependencies"
            assert len(outboxes(session)) == 1
        assert receive(session, command, "node.completed", body={"outputs": outputs(command)}) == EventDisposition.APPLIED
        assert receive(session, command, "node.completed", body={"outputs": outputs(command)}) == EventDisposition.DUPLICATE
    run = session.get(WorkflowRun, run_id)
    schedule = session.get(Schedule, result["schedule_id"])
    assert run.status == "completed"
    assert not schedule.awaiting_feedback
    assert schedule.status == "paused"
    schedule.status, schedule.next_run_at = "active", NOW
    assert WorkflowEngine(session, "test").tick_schedules(NOW + timedelta(days=2)) == []
    assert session.scalar(select(func.count()).select_from(Execution)) == 1
    commands = [json.loads(row.envelope_json) for row in outboxes(session)]
    assert len(commands) == 2
    assert {body["payload"]["operation"] for body in commands} == {"experiment.execute", "data.parse"}


def test_experiment_failure_does_not_start_parser_or_repeat(session):
    result = start(session)
    command = command_for(session, result["run_id"], "experiment")
    assert receive(session, command, "node.failed", body={"error": "simulated failure"}) == EventDisposition.APPLIED
    assert node_run(session, result["run_id"], "parse").status == "skipped"
    assert session.get(Schedule, result["schedule_id"]).status == "paused"
    assert len(outboxes(session)) == 1
    assert WorkflowEngine(session, "test").tick_schedules(NOW + timedelta(days=2)) == []


def test_parser_foreign_source_and_invalid_result_are_isolated(session):
    result = start(session)
    exp = command_for(session, result["run_id"], "experiment")
    receive(session, exp, "node.completed", body={"outputs": outputs(exp)})
    parser = command_for(session, result["run_id"], "parse")
    data = outputs(parser)
    data["result"]["source_artifact_id"] = "foreign"
    assert receive(session, parser, "node.completed", body={"outputs": data}) == EventDisposition.QUARANTINED
    assert node_run(session, result["run_id"], "parse").status == "queued"
