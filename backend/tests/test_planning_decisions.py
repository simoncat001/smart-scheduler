"""Operator forecasts over synthetic queue data. No broker, physical device or model."""
from datetime import timedelta

from sqlalchemy import select

from app.workflows.models import PlanningQueue
from test_planning_api import BASE, board, client, configure, preview, start
from workflow_fixtures import NOW, outboxes


def test_current_queue_follows_confirmed_order_even_when_a_short_job_would_be_better(client):
    configure(client)
    start(client)
    long = start(client, at=NOW - timedelta(minutes=1))
    brief = start(client)
    with client.app.state.database.session_factory.begin() as session:
        rows = list(session.scalars(select(PlanningQueue).order_by(PlanningQueue.ready_at)))
        rows[0].position, rows[0].duration = 1, 90
        rows[1].position, rows[1].duration = 2, 5
        rows[1].deadline_at = NOW + timedelta(minutes=70)
    data = board(client)
    ids = {task["run_id"]: task["id"] for task in data["tasks"]}
    assert [item["id"] for item in data["current"]["entries"]] == [ids[long], ids[brief]]
    assert [item["id"] for item in data["plan"]["entries"]] == [ids[brief], ids[long]]
    assert data["current"]["analysis"]["late"] == 1
    assert data["current"]["analysis"]["signals"][0]["action"] == "deadline"
    assert data["plan"]["analysis"]["late"] == 0
    assert data["impact"]["advanced"] == data["impact"]["delayed"] == 1
    assert data["current"]["analysis"]["mean_wait"] == 105.5
    compared = client.post(BASE + "/compare", json={"mode": "live", "revision": data["revision"]}).json()
    message = compared["recommendation"]["reason"]
    assert "1/1" in message and "42.5 分钟" in message and "推迟 1 项" in message
    assert {e["run_id"]: e["end"] for e in data["current"]["run_estimates"]}[brief] == 275
    assert {e["run_id"]: e["end"] for e in data["run_estimates"]}[brief] == 185
    short_window = client.get(BASE + "/board?horizon=70").json()
    assert not short_window["current"]["entries"]  # No silent leapfrog past an already confirmed long job.
    assert short_window["plan"]["metrics"]["throughput"] == 1
    proposal = preview(client, strategy="deadline")
    assert proposal["plan"]["strategy"] == "deadline"
    assert proposal["impact"] == data["impact"]
    assert proposal["expires_at"] and proposal["token"]
    with client.app.state.database.session_factory() as session:
        assert len(outboxes(session)) == 1
    assert client.post(BASE + "/apply", json={"token": proposal["token"], "confirmed": True}).status_code == 200
    assert board(client)["current"]["entries"][0]["id"] == ids[brief]


def test_unrecoverable_deadline_cites_earliest_end_and_explains_actual_bottleneck(client):
    configure(client)
    start(client)
    start(client)
    task = board(client)["tasks"][0]
    data = preview(client, overrides=[dict(id=task["id"], deadline=75)])
    entry = data["plan"]["entries"][0]
    assert (entry["earliest_end"], entry["slack"]) == (120, -45)
    analysis = data["plan"]["analysis"]
    assert analysis["signals"][0]["action"] == "review" and analysis["late"] == 1
    assert analysis["bottleneck"]["resource_id"] == "sputter"
    assert analysis["bottleneck"]["minutes"] == 60
    assert data["current"]["analysis"]["due"] == 0
    assert data["plan"]["analysis"]["due"] == 1
    assert data["impact"]["newly_late"] == 1
    assert data["current"]["entries"][0]["slack"] is None


def test_live_revision_is_lightweight_and_changes_with_queue(client, monkeypatch):
    configure(client)
    snapshot = board(client)
    monkeypatch.setattr("app.workflows.planning_api.build_plan", lambda *a, **kw: (_ for _ in ()).throw(AssertionError()))
    assert client.get(BASE + "/revision").json()["revision"] == snapshot["revision"]
    start(client)
    assert client.get(BASE + "/revision").json()["revision"] != snapshot["revision"]


def test_strategy_simulation_and_failed_validation_do_not_issue_simulation_tokens(client):
    trial = preview(client, mode="demo", strategy="flow")
    assert trial["plan"]["strategy"] == "flow" and "current" not in trial
    assert trial["token"] is None
    assert all(e["earliest_end"] <= e["end"] for e in trial["plan"]["entries"])
    preview(client, mode="demo", strategy="magic", expected=422)
    configure(client, status="maintenance")
    start(client)
    data = board(client)
    assert data["current"]["analysis"]["signals"][0]["action"] == "resource"
    assert data["plan"]["analysis"]["blocked"] == 1


def test_duration_stress_propagates_along_slots_and_dependencies():
    from app.workflows.planner import build_plan

    devices = [{"id": key, "available": [0], "capacity": 1, "status": "available"} for key in ("xrd", "eds")]
    tasks = [
        dict(id="a", resource_ids=["xrd"], priority=10, duration=15, high_duration=40, samples=10),
        dict(id="b", resource_ids=["xrd"], priority=1, duration=10, depends_on=["a"]),
        dict(id="c", resource_ids=["eds"], duration=10, depends_on=["b"], deadline=45),
    ]
    result = build_plan(tasks, devices)
    entries = {e["id"]: e for e in result["entries"]}
    assert (entries["c"]["end"], entries["c"]["stress_end"], entries["c"]["slack"]) == (35, 60, 10)
    assert result["analysis"]["signals"][0]["kind"] == "fragile"
    assert result["analysis"]["late"] == 0 and result["analysis"]["fragile"] == 1
    tasks[1].pop("depends_on")
    tasks[1]["ready"] = 15
    second = build_plan(tasks, devices)
    assert next(x["stress_end"] for x in second["entries"] if x["id"] == "c") == 60


def test_absolute_deadline_is_stable_across_resimulation_and_commit(client, monkeypatch):
    configure(client)
    start(client)
    start(client)
    key = board(client)["tasks"][0]["id"]
    edit = {"id": key, "deadline_at": "2026-10-10T18:30:00+08:00"}
    first = preview(client, overrides=[edit])
    assert first["tasks"][0]["deadline"] == 150
    monkeypatch.setattr("app.workflows.planning_api.utcnow", lambda: NOW + timedelta(minutes=12))
    second = preview(client, horizon=10080, strategy="flow", overrides=[edit])
    assert second["tasks"][0]["deadline"] == 138
    assert second["tasks"][0]["deadline_at"] == first["tasks"][0]["deadline_at"]
    result = client.post(BASE + "/apply", json={"token": second["token"], "confirmed": True})
    assert result.status_code == 200
    with client.app.state.database.session_factory() as session:
        assert session.get(PlanningQueue, key).deadline_at == NOW + timedelta(minutes=150)
    preview(client, expected=422, overrides=[{**edit, "deadline": 42}])
    preview(client, expected=422, overrides=[{**edit, "deadline_at": "2026-10-10T12:30:00"}])
    cleared = preview(client, overrides=[{"id": key, "deadline": None}])
    assert cleared["tasks"][0]["deadline"] is None
    assert cleared["current"]["tasks"][0]["deadline"] == 138


def test_history_exposes_median_and_tail_and_flags_active_overrun(client, monkeypatch):
    import json
    from app.models import Execution
    from app.workflows.engine import WorkflowEngine
    from app.workflows.schemas import WorkflowGraph
    from workflow_fixtures import event_for, make_execution, material_graph

    configure(client)
    with client.app.state.database.session_factory.begin() as session:
        execution, version = make_execution(session, WorkflowGraph(nodes=material_graph().nodes[:1]))
        engine = WorkflowEngine(session)
        for index, minutes in enumerate([5, 7, 12, 15, 45, None, None]):
            if index == 6:
                execution, _ = make_execution(session, WorkflowGraph(nodes=material_graph().nodes[:1]))
                execution.dispatch_payload = json.dumps({"workflow_version_id": version.id})
                session.flush()
            elif index:
                schedule = execution.schedule
                schedule.awaiting_feedback = False
                execution = Execution(schedule_id=schedule.id, scheduled_for=NOW, dispatched_at=NOW,
                                      dispatch_payload=json.dumps({"workflow_version_id": version.id}))
                session.add(execution)
                session.flush()
            due = NOW - timedelta(days=6 - index) if minutes else NOW
            engine.start(execution, version, due)
            if index < 6:
                engine.apply_event(event_for(session, execution.id, "magnetron_sputtering", kind="node.started"), due)
            if minutes:
                engine.apply_event(event_for(session, execution.id, "magnetron_sputtering",
                                             {"sample": {"id": index}}), due + timedelta(minutes=minutes))
    data = board(client)
    pending = data["tasks"][0]
    assert (pending["duration"], pending["high_duration"], pending["samples"]) == (12, 45, 5)
    assert data["resources"][0]["high_available"] == [45]
    result = preview(client, overrides=[{"id": pending["id"], "deadline": 60}])
    entry = result["plan"]["entries"][0]
    assert (entry["end"], entry["stress_end"]) == (24, 90)
    assert result["plan"]["analysis"]["fragile"] == 1
    monkeypatch.setattr("app.workflows.planning_api.utcnow", lambda: NOW + timedelta(minutes=20))
    after = board(client)
    assert after["resources"][0]["active"][0]["overrun"] == 8
    assert after["resources"][0]["available"] == [25]
    assert after["resources"][0]["status"] == "busy"
    assert any(alert.get("resource_id") == "sputter" for alert in after["alerts"])
    monkeypatch.setattr("app.workflows.planning_api.utcnow", lambda: NOW + timedelta(minutes=48))
    unknown = board(client)
    assert unknown["resources"][0]["available"] == [None]
    assert not unknown["plan"]["entries"] and not unknown["current"]["entries"]


def test_unmanaged_capacity_does_not_dilute_live_metrics_or_permit_real_inserts(client):
    configure(client)
    configure(client, key="unmanaged", instrument_code="eds", managed=False)
    start(client)
    start(client)
    data = board(client)
    assert data["plan"]["metrics"]["utilization"] == 4.35  # 60 / (1440 - 60)
    preview(client, expected=400, extra=[dict(id="extra-test", name="样品", priority=5,
                                              duration=10, resource_ids=["unmanaged"])])


def test_apply_rejects_silent_device_overrun_even_before_the_next_client_poll(client, monkeypatch):
    from datetime import UTC, datetime
    from app.workflows.engine import WorkflowEngine
    from workflow_fixtures import event_for

    configure(client)
    at = NOW - timedelta(minutes=58)
    active = start(client, at=at)
    with client.app.state.database.session_factory.begin() as session:
        event = event_for(session, active, "magnetron_sputtering", kind="node.started")
        WorkflowEngine(session).apply_event(event, at)
    start(client)
    data = preview(client)
    assert data["resources"][0]["available"] == [2]
    expiry = NOW + timedelta(minutes=2)
    assert datetime.fromisoformat(data["expires_at"]) == expiry.replace(tzinfo=UTC)
    monkeypatch.setattr("app.workflows.planning_api.utcnow", lambda: expiry)
    assert board(client)["revision"] == data["revision"]
    response = client.post(BASE + "/apply", json=dict(token=data["token"], confirmed=True))
    assert response.status_code == 409
    with client.app.state.database.session_factory() as session:
        assert session.scalar(select(PlanningQueue)).position is None and len(outboxes(session)) == 1


def test_live_comparison_reuses_the_same_candidate_schedules(client, monkeypatch):
    from app.workflows import planner

    configure(client)
    start(client)
    start(client)
    revision = board(client)["revision"]
    calls = []
    original = planner._greedy

    def record(jobs, horizon, order, rule):
        calls.append(rule)
        return original(jobs, horizon, order, rule)

    monkeypatch.setattr(planner, "_greedy", record)
    result = client.post(BASE + "/compare", json=dict(mode="live", revision=revision, horizon=1440))
    assert result.status_code == 200 and len(result.json()["options"]) == 3
    assert sorted(calls) == ["balanced", "deadline", "fcfs", "flow"]


def test_compare_on_one_snapshot_explains_tradeoffs_without_tokens_or_writes(client):
    from app.workflows.models import PlanningDecision

    configure(client)
    start(client)
    for _ in range(4):
        start(client)
    live = board(client)
    keys = [task["id"] for task in live["tasks"]]
    edits = [{"id": keys[0], "duration": 50, "deadline": 110}]
    edits.extend({"id": key, "duration": 20} for key in keys[1:])
    request = dict(mode="live", revision=live["revision"], horizon=120, overrides=edits)
    response = client.post(BASE + "/compare", json=request)
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["revision"] == live["revision"] and "token" not in data
    options = {row["strategy"]: row for row in data["options"]}
    assert data["reference"]["due"] == 0 and data["due"] == 1
    assert set(options) == {"balanced", "deadline", "flow"}
    assert options["balanced"]["completed"] == 3 and options["balanced"]["timely"] == 0
    assert options["deadline"]["completed"] == 1 and options["deadline"]["timely"] == 1
    assert data["recommendation"]["strategy"] is None and "交期" in data["recommendation"]["reason"]
    assert all("token" not in opt and "impact" in opt for opt in options.values())
    with client.app.state.database.session_factory() as session:
        assert len(outboxes(session)) == 1 and session.scalar(select(PlanningDecision)) is None
    assert board(client)["tasks"] == live["tasks"]
    assert client.post(BASE + "/compare", json={**request, "use_model": True}).status_code == 422
    start(client)
    assert client.post(BASE + "/compare", json=request).status_code == 409


def test_compare_only_recommends_when_no_other_goal_suffers_and_summarizes_ties(client):
    configure(client)
    start(client)
    start(client)
    live = board(client)
    body = dict(mode="live", revision=live["revision"], horizon=180)
    result = client.post(BASE + "/compare", json=body).json()
    assert result["recommendation"]["strategy"] is None and "一致" in result["recommendation"]["reason"]
    assert result["reference"]["completed"] == 1
    assert result["reference"]["mean_wait"] == 60
    with client.app.state.database.session_factory.begin() as session:
        row = session.scalar(select(PlanningQueue))
        row.priority, row.position, row.duration = 1, 1, 20
    start(client)
    live = board(client)
    body.update(revision=live["revision"], horizon=240)
    result = client.post(BASE + "/compare", json=body).json()
    assert result["recommendation"]["strategy"] == "flow"
    assert result["reference"]["completed"] == 2
    assert result["options"][0]["impact"]["delayed"] == 1
    assert result["options"][2]["mean_wait"] < result["options"][0]["mean_wait"]


def test_compare_explains_actual_wait_and_deadline_tradeoff_without_picking_a_winner(client):
    demo = board(client, "demo")
    response = client.post(BASE + "/compare", json=dict(mode="demo", revision=demo["revision"]))
    assert response.status_code == 200
    data = response.json()
    choices = {entry["strategy"]: entry for entry in data["options"]}
    saved = choices["deadline"]["mean_wait"] - choices["flow"]["mean_wait"]
    missed = choices["deadline"]["timely"] - choices["flow"]["timely"]
    reason = data["recommendation"]["reason"]
    assert data["recommendation"]["strategy"] is None
    assert "少等待" in reason and "保交期" in reason
    assert f"{saved:.1f} 分钟" in reason and f"少 {missed} 项" in reason


def test_operator_can_resolve_ambiguous_assistant_preview_without_editing_every_run(client, monkeypatch):
    configure(client)
    start(client)
    start(client)
    start(client)
    tasks = board(client)["tasks"]

    class Model:
        def complete_json(self, system, payload):
            calls.append([row["id"] for row in payload["tasks"]])
            return {"overrides": [{"id": tasks[0]["id"], "priority": 9}]}
    calls = []
    monkeypatch.setattr("app.workflows.planning_api.get_assistant_model", lambda request: Model())
    query = dict(prompt=f"优先安排{tasks[0]['name']}，两小时内完成", use_model=True)
    ambiguous = preview(client, **query)
    assert not calls and ambiguous["token"] is None
    assert set(ambiguous["intent"]["choices"]) == {t["id"] for t in tasks}
    scoped = preview(client, **query, scope_id=tasks[1]["id"])
    assert calls == [[tasks[1]["id"]]]
    assert scoped["intent"]["source"] == "rules"
    assert scoped["intent"]["overrides"] == [{"id": tasks[1]["id"], "priority": 10, "deadline": 120}]
    assert scoped["token"]
    preview(client, expected=400, **query, scope_id="missing")


def test_flow_forecast_serializes_future_parallel_nodes_on_one_shared_managed_device(client):
    configure(client, instrument_code="")
    first = start(client)
    data = board(client)
    # First prep, three nominally parallel instrument tasks sharing one slot, then the parser.
    only, = data["current"]["run_estimates"]
    assert only["end"] == 300 and only["resource_delay"] == 120
    assert "磁控溅射" in only["reason"]
    second = start(client)
    forecast = board(client)["current"]["run_estimates"]
    # Already queued work takes precedence over speculative future nodes.
    assert {r["run_id"]: r["end"] for r in forecast} == {first: 360, second: 540}
    assert {r["run_id"]: r["resource_delay"] for r in forecast} == {first: 180, second: 300}
    with client.app.state.database.session_factory() as session:
        assert len(outboxes(session)) == 1
        assert len(list(session.scalars(select(PlanningQueue)))) == 1


def test_future_device_queue_respects_independent_capacity_and_reacts_to_unavailability(client):
    configure(client, instrument_code="", capacity=2)
    run = start(client)
    estimate, = board(client)["run_estimates"]
    assert estimate["run_id"] == run and estimate["end"] == 240 and estimate["resource_delay"] == 60
    configure(client, instrument_code="", capacity=2, status="maintenance")
    unavailable, = board(client)["run_estimates"]
    assert unavailable["end"] is None
    assert "不可用" in unavailable["reason"]


def test_assistant_keeps_clock_deadlines_exact_when_preview_starts_between_minutes(client, monkeypatch):
    configure(client)
    start(client)
    start(client)
    title = board(client)["tasks"][0]["name"]
    monkeypatch.setattr("app.workflows.planning_api.utcnow", lambda: NOW + timedelta(seconds=35))
    clock = preview(client, prompt=f"{title}今天18:30前完成")
    assert clock["tasks"][0]["deadline"] == 149
    assert clock["tasks"][0]["deadline_at"] == "2026-10-10T10:30:00+00:00"
    relative = preview(client, prompt=f"{title}两小时内完成")
    assert relative["tasks"][0]["deadline_at"] == "2026-10-10T10:00:35+00:00"
