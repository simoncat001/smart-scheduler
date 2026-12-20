"""Queue integration with real transactions, no Kafka, equipment or remote models."""
from datetime import timedelta
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.config import Settings
from app.main import create_app
from app.workflows.engine import WorkflowEngine
from app.workflows.models import PlanningDecision, PlanningQueue, ResourceReservation
from app.workflows.schemas import EventDisposition
from workflow_fixtures import NOW, command_for, event_for, make_execution, material_graph, node_run, outboxes


BASE = "/api/v1/planning"
PREP = "magnetron_sputtering"
DEVICE = dict(name="磁控溅射", gateway_id="device-gateway", adapter_id="simulator", instrument_code=PREP,
              capacity=1, managed=True, status="available")


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr("app.workflows.planning_api.utcnow", lambda: NOW)
    app = create_app(Settings(database_url=f"sqlite:///{tmp_path / 'isolated.db'}",
                              assistant_settings_path=str(tmp_path / "none.json"),
                              scheduler_enabled=False, messaging_enabled=False))
    with TestClient(app) as c:
        yield c


def board(client, mode="live"):
    result = client.get(BASE + "/board", params={"mode": mode})
    assert result.status_code == 200, result.text
    return result.json()


def configure(client, key="sputter", expected=200, **changes):
    payload = {**DEVICE, "revision": board(client)["revision"], **changes}
    response = client.put(BASE + "/resources/" + key, json=payload)
    assert response.status_code == expected, response.text


def preview(client, mode="live", expected=200, **changes):
    result = client.post(BASE + "/simulate", json={
        "mode": mode, "revision": board(client, mode)["revision"], **changes,
    })
    assert result.status_code == expected, result.text
    return result.json()


def start(client, graph=None, at=NOW):
    with client.app.state.database.session_factory.begin() as session:
        execution, version = make_execution(session, graph)
        run = WorkflowEngine(session).start(execution, version, at)
        return run.execution_id


def test_simulations_and_history_never_dispatch(client, monkeypatch):
    assert board(client)["tasks"] == board(client, "replay")["tasks"] == []
    demo = board(client, "demo")
    assert len(demo["tasks"]) == 18
    request = dict(extra=[dict(id="extra-test", name="插单", duration=10, priority=10, resource_ids=["sputter"])])
    result = preview(client, "demo", prompt="优先安排 A 组 TiZrNbV 制备", **request)
    assert result["intent"]["overrides"][0]["priority"] == 10
    assert result["token"] is None and result["impact"]["changes"]
    assert len(board(client, "demo")["tasks"]) == 18
    preview(client, "demo", expected=400, overrides=[dict(id="missing", priority=1)])
    preview(client, "demo", expected=422, overrides=[dict(id="a", priority=None)])
    preview(client, "demo", expected=422, overrides=[dict(id="a", duration=0)])
    preview(client, "demo", expected=400, extra=request["extra"] * 2)

    class Model:
        def complete_json(self, system, payload):
            assert set(payload["tasks"][0]) == {"id", "name", "resource_ids"}
            return {"overrides": [{"id": "a", "priority": 4}]}

    monkeypatch.setattr("app.workflows.planning_api.get_assistant_model", lambda request: Model())
    assert preview(client, "demo", use_model=True, prompt="调整优先级")["intent"]["source"] == "model"
    with client.app.state.database.session_factory() as session:
        assert not outboxes(session) and not session.scalar(select(PlanningDecision))


def test_managed_queue_confirmation_and_order(client):
    configure(client)
    first = start(client)
    second = start(client, at=NOW + timedelta(seconds=1))
    third = start(client, at=NOW + timedelta(seconds=2))
    data = board(client)
    assert data["resources"][0]["status"] == "busy"
    assert [t["run_id"] for t in data["tasks"]] == [second, third]
    configure(client, managed=False, expected=409)
    configure(client, capacity=2, expected=409)
    assert preview(client, extra=[dict(id="extra-t", name="临时", duration=10, priority=10,
                                       resource_ids=["sputter"])])["token"] is None
    target = data["tasks"][1]["id"]
    result = preview(client, overrides=[dict(id=target, priority=10, duration=10, deadline=70)])
    assert result["plan"]["entries"][0]["id"] == target
    token = result["token"]
    assert client.post(BASE + "/apply", json=dict(token=token, confirmed=False)).status_code == 422
    assert board(client)["revision"] == data["revision"]
    with client.app.state.database.session_factory() as session:
        assert len(outboxes(session)) == 1 and session.get(PlanningQueue, target).position is None
    assert client.post(BASE + "/apply", json=dict(token=token, confirmed=True)).json() == {"applied": 2}
    assert client.post(BASE + "/apply", json=dict(token=token, confirmed=True)).status_code == 409
    with client.app.state.database.session_factory.begin() as session:
        assert session.get(PlanningQueue, target).deadline_at == NOW + timedelta(minutes=70)
        assert len(outboxes(session)) == 1
        engine = WorkflowEngine(session)
        engine.advance(third, NOW + timedelta(days=1))
        assert len(outboxes(session)) == 1  # Prediction never releases an occupied device.
        assert engine.apply_event(event_for(session, first, PREP, {"sample": {"id": "specimen"}}), NOW) == EventDisposition.APPLIED
        engine.advance(second, NOW)
        assert node_run(session, second, PREP).status == "waiting_resource"
        engine.advance(third, NOW)
        assert node_run(session, third, PREP).status == "queued"
        assert len(outboxes(session)) == 5  # One preparation, three unmanaged uploads and the newly admitted node.
    assert board(client)["resources"][0]["active"][0]["run_id"] == third


def test_devices_offline_maintenance_capacity_and_revisions(client, monkeypatch):
    original = board(client)["revision"]
    configure(client, status="offline", capacity=2)
    configure(client, revision=original, expected=409)
    configure(client, key="wildcard", instrument_code="", expected=409)
    configure(client, adapter_id="other", expected=409)
    runs = [start(client, at=NOW + timedelta(seconds=i)) for i in range(3)]
    assert len(board(client)["plan"]["blocked"]) == 3
    configure(client, status="maintenance", capacity=2)
    assert preview(client)["token"] is None
    configure(client, capacity=2)
    token = preview(client)["token"]
    configure(client, name="改名", capacity=2)
    assert client.post(BASE + "/apply", json=dict(token=token, confirmed=True)).status_code == 409
    fresh = preview(client)["token"]
    monkeypatch.setattr("app.workflows.planning_api.utcnow", lambda: NOW + timedelta(minutes=10))
    assert client.post(BASE + "/apply", json=dict(token=fresh, confirmed=True)).status_code == 409
    with client.app.state.database.session_factory.begin() as session:
        engine = WorkflowEngine(session)
        for run in reversed(runs):
            engine.advance(run, NOW)
        assert len(outboxes(session)) == 2
    data = board(client)
    assert data["tasks"][0]["run_id"] == runs[2]
    assert {item["slot"] for item in data["resources"][0]["active"]} == {1, 2}


def test_unmanaged_legacy_route_and_timeout_hold(client):
    configure(client, managed=False)
    start(client)
    configure(client, expected=409)
    assert not board(client)["resources"][0]["active"]


def test_timeout_requires_reconciliation(client):
    configure(client)
    start(client)
    second = start(client)
    key = board(client)["resources"][0]["active"][0]["id"]
    endpoint = BASE + "/release/" + key
    ack = dict(confirmed=True, reason="现场已停机且无待执行指令")
    assert client.post(endpoint, json=ack).status_code == 409
    with client.app.state.database.session_factory.begin() as session:
        assert WorkflowEngine(session).expire(NOW + timedelta(minutes=90)) == 1
    resource = board(client)["resources"][0]
    assert resource["status"] == "uncertain" and not board(client)["plan"]["entries"]
    assert client.post(endpoint, json=dict(confirmed=True, reason=" ")).status_code == 422
    assert client.post(endpoint, json=ack).status_code == 200
    assert client.post(endpoint, json=ack).status_code == 409
    with client.app.state.database.session_factory.begin() as session:
        assert session.get(ResourceReservation, key).active_slot is None
        assert ack["reason"] in session.scalar(select(PlanningDecision)).changes_json
        WorkflowEngine(session).advance(second, NOW)
        assert node_run(session, second, PREP).status == "queued"


def test_opt_in_parser_retry_uses_delay_attempt_limit_and_original_input(client):
    graph = material_graph()
    parser = next(n for n in graph.nodes if n.id == "parse")
    parser.config["auto_retry"] = True
    parser.retry_policy.max_attempts = 2
    run = start(client, graph)
    with client.app.state.database.session_factory.begin() as session:
        engine = WorkflowEngine(session)
        engine.apply_event(event_for(session, run, PREP, {"sample": {"n": 1}}), NOW)
        for key in ["xrd", "eds", "nanoindentation"]:
            engine.apply_event(event_for(session, run, key, {"result": {"n": 1}}), NOW)
        attempt = command_for(session, run, "parse")
        failed = event_for(session, run, "parse", kind="node.failed")
        engine.apply_event(failed, NOW)
        assert node_run(session, run, "parse").status == "retry_wait"
        assert engine.apply_event(failed, NOW) == EventDisposition.IGNORED_STALE
        engine.advance(run, NOW + timedelta(seconds=29))
        assert len(outboxes(session)) == 5
        engine.pause(run, NOW)
        engine.advance(run, NOW + timedelta(seconds=31))
        assert len(outboxes(session)) == 5
        engine.resume(run, NOW + timedelta(seconds=32))
        retry = command_for(session, run, "parse")
        assert retry.attempt == 2 and attempt.payload["inputs"] == retry.payload["inputs"]
        assert engine.apply_event(failed, NOW) == EventDisposition.QUARANTINED
        engine.apply_event(event_for(session, run, "parse", kind="node.failed"), NOW + timedelta(minutes=1))
        engine.advance(run, NOW + timedelta(minutes=10))
        assert node_run(session, run, "parse").status == "failed" and len(outboxes(session)) == 6


def test_experiment_and_observation_endpoints(client):
    params = {"metric": "hardness", "parameters": "temperature"}
    assert client.get(BASE + "/observations", params=params).json() == {"observations": []}
    result = client.post(BASE + "/experiment", json={
        "metric": "hardness", "direction": "max", "target": 3, "bounds": {"temperature": [20, 100]},
    })
    assert result.status_code == 200 and len(result.json()["recommendations"]) == 3
    assert client.post(BASE + "/apply", json=dict(token=str(uuid4()), confirmed=True)).status_code == 409


def test_run_estimate_uses_longest_parallel_branch_and_recomputes_on_edit(client):
    configure(client)
    first = start(client)
    next_run = start(client)
    data = board(client)
    estimates = {e["run_id"]: e["end"] for e in data["run_estimates"]}
    # Preparation + three simultaneous measurements + parser are three sequential hours.
    assert estimates == {first: 180, next_run: 240}
    changed = preview(client, overrides=[dict(id=data["tasks"][0]["id"], duration=10)])
    assert {e["run_id"]: e["end"] for e in changed["run_estimates"]}[next_run] == 190
    assert "_timelines" not in changed
    configure(client, status="maintenance")
    blocked = board(client)
    assert {e["run_id"]: e["end"] for e in blocked["run_estimates"]}[next_run] is None
    with client.app.state.database.session_factory.begin() as session:
        WorkflowEngine(session).pause(next_run, NOW)
    assert not board(client)["tasks"]


def test_occupied_device_poll_avoids_rewriting_runtime(client):
    from workflow_fixtures import recorded_queries

    configure(client)
    start(client)
    waiting = start(client)
    with client.app.state.database.session_factory.begin() as session:
        with recorded_queries(session) as queries:
            WorkflowEngine(session).advance(waiting, NOW + timedelta(minutes=1))
        assert not any(s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) for s in queries)


def test_duration_median_is_scoped_to_pinned_version_and_node(client):
    import json
    from app.models import Execution, Schedule
    from app.workflows.models import WorkflowVersion

    configure(client)
    with client.app.state.database.session_factory.begin() as session:
        execution, version = make_execution(session)
        engine = WorkflowEngine(session)
        for index, minutes in enumerate([3, 12, 75, None]):
            if index:
                schedule = session.get(Schedule, execution.schedule_id)
                schedule.awaiting_feedback = False
                execution = Execution(schedule_id=schedule.id, scheduled_for=NOW, dispatched_at=NOW,
                                      dispatch_payload=json.dumps({"workflow_version_id": version.id}))
                session.add(execution)
                session.flush()
            engine.start(execution, session.get(WorkflowVersion, version.id), NOW)
            if minutes is None:
                break
            engine.apply_event(event_for(session, execution.id, PREP, kind="node.started"), NOW)
            engine.apply_event(event_for(session, execution.id, PREP, {"sample": {"id": index}}),
                               NOW + timedelta(minutes=minutes))
            for key in ("xrd", "eds", "nanoindentation"):
                engine.apply_event(event_for(session, execution.id, key, {"result": {"n": 1}}), NOW)
            engine.apply_event(event_for(session, execution.id, "parse", {"result": {"n": 1}}), NOW)
    start(client)
    data = board(client)
    assert data["resources"][0]["available"] == [12]
    assert data["tasks"][0]["duration"] == 60 and data["tasks"][0]["samples"] == 0
