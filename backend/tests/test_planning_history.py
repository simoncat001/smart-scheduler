"""Replay uses isolated rows only. No worker or gateway is started."""
from datetime import timedelta
import json

from app.workflows.models import NodeAttempt, NodeRun, WorkflowListDeletion, WorkflowRun, WorkflowVersion
from app.workflows.planner import build_plan
from app.workflows.planning_history import demo_data, replay_data
from test_workflow_runtime import session
from workflow_fixtures import NOW, make_execution, recorded_queries


def _run(session):
    execution, version = make_execution(session)
    session.add(WorkflowRun(execution_id=execution.id, workflow_version_id=version.id, status="completed"))
    session.flush()
    return execution.id


def _attempt(session, run_id, node_id, minute, *, code="xrd", adapter="simulator", started=True):
    node = NodeRun(run_id=run_id, node_id=node_id, attempt=1, status="completed")
    session.add(node)
    session.flush()
    created = NOW + timedelta(minutes=minute)
    command = dict(gateway_id="test-gateway", adapter_id=adapter,
                   payload=dict(config=dict(instrument_code=code), inputs={"private": "omit-this-field"}))
    attempt = NodeAttempt(node_run_id=node.id, attempt=1, command_json=json.dumps(command),
                          status="completed", created_at=created, accepted_at=created + timedelta(minutes=1),
                          started_at=created + timedelta(minutes=2) if started else None,
                          completed_at=created + timedelta(minutes=6, seconds=1))
    session.add(attempt)
    session.flush()
    return attempt


def test_demo_is_fresh_unmanaged_and_spans_a_day_with_parallel_operations():
    resources, tasks, alerts = demo_data()
    result = build_plan(tasks, resources)
    assert alerts and all(not r["managed"] and not r["active"] for r in resources)
    assert result["metrics"]["throughput"] == len(tasks)
    assert 720 < result["metrics"]["makespan"] <= 1440
    assert result["metrics"]["on_time"] > result["baseline"]["metrics"]["on_time"]
    assert sum(e["start"] == 0 for e in result["entries"]) >= 2
    tasks[0]["priority"] = 10
    assert demo_data()[1][0]["priority"] != 10


def test_demo_illustrates_a_real_wait_vs_deadline_tradeoff_and_duration_uncertainty():
    resources, tasks, _ = demo_data()
    delivery = build_plan(tasks, resources, strategy="deadline")
    flow = build_plan(tasks, resources, strategy="flow")
    assert delivery["metrics"]["throughput"] == flow["metrics"]["throughput"] == len(tasks)
    assert delivery["metrics"]["on_time"] > flow["metrics"]["on_time"]
    assert delivery["analysis"]["mean_wait"] > flow["analysis"]["mean_wait"]
    warnings = {s["id"] for s in delivery["analysis"]["signals"] if s["kind"] == "fragile"}
    assert {"b", "b-xrd"} <= warnings


def test_replay_groups_by_full_route_and_traverses_join_within_the_same_run(session):
    assert replay_data(session) == (None, [], [], [])
    first, second = _run(session), _run(session)
    prep = _attempt(session, first, "magnetron_sputtering", 0, code="sputter")
    xrd = _attempt(session, first, "xrd", 8)
    other_xrd = _attempt(session, second, "xrd", 10)
    parse = _attempt(session, first, "parse", 18, adapter="manage_db", started=False)
    failed = _attempt(session, second, "parse", 28)
    failed.status = "failed"
    session.commit()
    with recorded_queries(session) as queries:
        anchor, resources, tasks, alerts = replay_data(session)
    assert len(queries) == 2
    assert anchor == NOW and anchor.tzinfo is None
    assert len(resources) == 3 and all(not r["managed"] for r in resources)
    by_id = {t["id"]: t for t in tasks}
    assert set(by_id) == {prep.id, xrd.id, other_xrd.id, parse.id}
    assert by_id[xrd.id]["resource_ids"] == by_id[other_xrd.id]["resource_ids"]
    assert by_id[xrd.id]["depends_on"] == [prep.id]
    assert by_id[other_xrd.id]["depends_on"] == []
    assert by_id[parse.id]["depends_on"] == [xrd.id]
    assert by_id[xrd.id]["ready"] == 8 and by_id[xrd.id]["duration"] == 5
    assert by_id[parse.id]["duration"] == 6
    assert any(a["severity"] == "warning" for a in alerts)
    assert "omit-this-field" not in json.dumps([tasks, resources, alerts])
    assert build_plan(tasks, resources)["metrics"]["throughput"] == 4
    assert not (session.new or session.dirty or session.deleted)


def test_replay_caps_history_and_uses_the_pinned_route_without_a_command(session):
    run_id = _run(session)
    node = NodeRun(run_id=run_id, node_id="xrd", attempt=81, status="completed")
    session.add(node)
    session.flush()
    for i in range(81):
        created = NOW + timedelta(minutes=i)
        session.add(NodeAttempt(node_run_id=node.id, attempt=i + 1, status="completed", created_at=created,
                                started_at=created, completed_at=created + timedelta(seconds=5)))
    session.commit()
    anchor, resources, tasks, _ = replay_data(session)
    assert anchor == NOW + timedelta(minutes=1)
    assert len(resources) == 1 and resources[0]["instrument_code"] == "xrd"
    assert [t["ready"] for t in tasks] == list(range(80))
    assert all(t["duration"] == 1 and t["samples"] == 1 for t in tasks)


def test_replay_excludes_hidden_runs_and_workflows(session):
    hidden_run, hidden_flow, visible = (_run(session) for _ in range(3))
    for i, run_id in enumerate((hidden_run, hidden_flow, visible)):
        _attempt(session, run_id, "xrd", i)
    version_id = session.get(WorkflowRun, hidden_flow).workflow_version_id
    flow_id = session.get(WorkflowVersion, version_id).definition_id
    session.merge(WorkflowListDeletion(kind="run", entity_id=hidden_run, deleted_at=NOW))
    session.merge(WorkflowListDeletion(kind="workflow", entity_id=flow_id, deleted_at=NOW))
    session.commit()
    anchor, _, tasks, _ = replay_data(session)
    assert [t["run_id"] for t in tasks] == [visible]
    assert anchor == NOW + timedelta(minutes=2)
