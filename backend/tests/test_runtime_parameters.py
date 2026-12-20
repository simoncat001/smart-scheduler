"""Runtime parameter defaults, overrides and immutable command delivery (isolated DB)."""
import json

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from app.database import Database
from app.models import Execution, Schedule
from app.workflows.api import build_workflow_router
from app.workflows.compact import encode_command
from app.workflows.engine import WorkflowEngine
from app.workflows.definitions import DefinitionService
from app.workflows.parameters import RuntimeParameterService
from app.workflows.protocol import event_payload
from app.workflows.schemas import WorkflowGraph
from test_workflow_scheduling import make_schedule
from workflow_fixtures import NOW, command_for, event_for, material_graph


@pytest.fixture
def session(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'parameters.db'}")
    database.create_schema()
    with database.session_factory() as session:
        yield session
    database.dispose()


def parameter_graph():
    graph = material_graph().model_dump(mode="json", by_alias=True)
    graph["nodes"][0]["runtime_params"] = {"duration": 60, "enabled": True}
    graph["nodes"][1]["runtime_params"] = {"angle": 70, "scan": {"min": 1, "max": 5}}
    return WorkflowGraph.model_validate(graph)


def client_for(session):
    def sessions():
        yield session
    app = FastAPI()
    app.include_router(build_workflow_router(sessions))
    return TestClient(app)


def test_schedule_overrides_merge_per_key_and_freeze_before_downstream_dispatch(session):
    schedule, _ = make_schedule(session, graph=parameter_graph())
    payload = json.loads(schedule.payload)
    payload["node_runtime_params"] = {"magnetron_sputtering": {"duration": 90},
                                      "xrd": {"angle": 80, "scan": {"min": 2}}}
    schedule.payload = json.dumps(payload)
    session.commit()
    engine = WorkflowEngine(session)
    run = engine.tick_schedules(NOW)[0]
    assert command_for(session, run.execution_id, "magnetron_sputtering").payload["runtime_params"] == {
        "duration": 90, "enabled": True}
    # Editing the schedule while a predecessor runs must not alter a later command.
    payload["node_runtime_params"]["xrd"] = {"angle": 99}
    schedule.payload = json.dumps(payload)
    session.commit()
    engine.apply_event(event_for(session, run.execution_id, "magnetron_sputtering", {"sample": {"id": "a"}}), NOW)
    assert command_for(session, run.execution_id, "xrd").payload["runtime_params"] == {
        "angle": 80, "scan": {"min": 2}}


def test_schedule_parameter_api_preserves_payload_and_allows_changes_for_next_round(session):
    schedule, _ = make_schedule(session, graph=parameter_graph())
    WorkflowEngine(session).tick_schedules(NOW)
    session.commit()
    with client_for(session) as client:
        path = f"/api/v1/schedules/{schedule.id}/workflow/parameters"
        saved = client.put(path, json={"node_runtime_params": {"xrd": {"angle": 85}}})
        assert saved.status_code == 200, saved.text
        assert saved.json()["node_runtime_params"] == {"xrd": {"angle": 85}}
        xrd = next(node for node in client.get(path).json()["nodes"] if node["id"] == "xrd")
        assert xrd["defaults"] == {"angle": 70, "scan": {"min": 1, "max": 5}}
        assert xrd["effective"] == {"angle": 85, "scan": {"min": 1, "max": 5}}
        assert json.loads(session.get(Schedule, schedule.id).payload)["sample_batch"] == "TEST"
        assert client.put(path, json={"node_runtime_params": {"unknown": {"angle": 1}}}).status_code == 400
        assert client.put(path, json={"node_runtime_params": {"xrd": []}}).status_code == 422
        assert client.put(path, json={"node_runtime_params": {"xrd": {" ": 1}}}).status_code == 422
        assert client.put(path, json={"node_runtime_params": {}}).status_code == 200
        assert client.get(path).json()["node_runtime_params"] == {}


def test_one_shot_parameters_are_delivered_in_compact_command_and_deduplicated(session):
    with client_for(session) as client:
        body = {"request_id": "parameters-once", "node_runtime_params": {
            "experiment": {"angle": 70, "enabled": True}, "parse": {"method": "fit"}}}
        path = "/api/v1/test-flows/ellipsometer/runs"
        response = client.post(path, json=body)
        assert response.status_code == 201, response.text
        run_id = response.json()["run_id"]
        command = command_for(session, run_id, "experiment")
        assert encode_command(command).params["runtime_params"] == {"angle": 70, "enabled": True}
        assert client.post(path, json=body).json()["run_id"] == run_id
        changed = {**body, "node_runtime_params": {"experiment": {"angle": 80}}}
        assert client.post(path, json=changed).status_code == 409
        invalid = {**body, "request_id": "invalid-node", "node_runtime_params": {"foreign": {"x": 1}}}
        assert client.post(path, json=invalid).status_code == 400
        completed = event_for(session, run_id, "experiment", {
            "package": {"run_id": run_id, "sample_id": command.payload["execution_context"]["sample_id"],
                        "experiment_batch_id": command.payload["execution_context"]["experiment_batch_id"],
                        "instrument_code": "ellipsometer", "artifact_ref": {"artifact_id": "isolated-data"}}})
        completed = completed.model_copy(update={"payload": event_payload(command, "node.completed", completed.payload)})
        assert WorkflowEngine(session).apply_event(completed, NOW).value == "applied"
        assert encode_command(command_for(session, run_id, "parse")).params["runtime_params"] == {"method": "fit"}


def test_invalid_schedule_override_cannot_create_a_partial_run(session):
    schedule, _ = make_schedule(session)
    schedule.payload = json.dumps({"node_runtime_params": {"typo": {"angle": 70}}})
    session.commit()
    with pytest.raises(ValueError, match="unknown.*node"):
        WorkflowEngine(session).tick_schedules(NOW)
    session.rollback()
    assert session.query(Execution).count() == 0


def test_rebind_refuses_orphaning_existing_node_overrides(session):
    schedule, _ = make_schedule(session, graph=parameter_graph())
    RuntimeParameterService(session).update(schedule.id, {"xrd": {"angle": 85}})
    graph = parameter_graph().model_dump(mode="json", by_alias=True)
    for node in graph["nodes"]:
        if node["id"] == "xrd":
            node["id"] = "xrd-new"
    graph["positions"]["xrd-new"] = graph["positions"].pop("xrd")
    for edge in graph["edges"]:
        for side in ("source", "target"):
            if edge[side] == "xrd": edge[side] = "xrd-new"
    definitions = DefinitionService(session)
    draft = definitions.create("replacement", WorkflowGraph.model_validate(graph))
    version = definitions.publish(draft.id, draft.revision)
    session.commit()
    with pytest.raises(ValueError, match="unknown.*node"):
        definitions.bind(schedule.id, version.id)
    session.rollback()
    assert RuntimeParameterService(session).read(schedule.id)["node_runtime_params"] == {"xrd": {"angle": 85}}


@pytest.mark.parametrize("overrides,angle", [({}, 70), ({"xrd": {"angle": 85}}, 85)])
def test_latest_schedule_overrides_survive_workflow_completion(session, overrides, angle):
    schedule, _ = make_schedule(session, graph=parameter_graph())
    engine = WorkflowEngine(session)
    first = engine.tick_schedules(NOW)[0]
    RuntimeParameterService(session).update(schedule.id, overrides)
    engine.apply_event(event_for(session, first.execution_id, "magnetron_sputtering", {"sample": {"id": "a"}}), NOW)
    for node_id in ("xrd", "eds", "nanoindentation"):
        engine.apply_event(event_for(session, first.execution_id, node_id, {"result": {"source": node_id}}), NOW)
    engine.apply_event(event_for(session, first.execution_id, "parse", {"result": {"value": 13}}), NOW)
    assert session.get(Execution, first.execution_id).status == "success"
    assert json.loads(schedule.payload)["node_runtime_params"] == overrides

    due = schedule.next_run_at
    second = engine.tick_schedules(due)[0]
    engine.apply_event(event_for(session, second.execution_id, "magnetron_sputtering", {"sample": {"id": "b"}}), due)
    assert command_for(session, second.execution_id, "xrd").payload["runtime_params"]["angle"] == angle
