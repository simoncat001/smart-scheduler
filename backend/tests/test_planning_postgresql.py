"""Real transaction races in per-test PostgreSQL schemas. Commands stay in the outbox."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from app.database import Database
from app.models import Execution
from app.services.exceptions import ConflictError
from app.workflows.engine import WorkflowEngine
from app.workflows.models import (
    MessageOutbox, NodeAttempt, NodeRun, PlanningDecision, PlanningQueue, ResourceReservation,
    WorkflowVersion,
)
from app.workflows.planning_api import Override, Preview, Resource, _apply, _preview, _save_preview
from app.workflows.planning_board import read_board
from app.workflows.planning_resources import configure, snapshot
from app.workflows.schemas import EventDisposition, WorkflowGraph
from test_postgres_migration import target
from workflow_fixtures import NOW, event_for, make_execution, material_graph, node_run


@pytest.fixture
def pg(target):
    # The shared target fixture requires SMART_SCHEDULER_TEST_POSTGRES_URL and
    # gives each test its own search_path, including its own planning revisions.
    database = Database(target)
    try:
        assert database.engine.dialect.name == "postgresql"
        database.create_schema()
        yield database
    finally:
        database.dispose()


def _race(pg, action, args):
    ready = Barrier(len(args))

    def execute(arg):
        with pg.session_factory() as session:
            # Establish distinct connections before racing and bound failures on lock contention.
            session.connection().exec_driver_sql("SET LOCAL lock_timeout = '5s'")
            ready.wait(timeout=10)
            result = action(session, arg)
            session.commit()
            return result

    with ThreadPoolExecutor(max_workers=len(args)) as pool:
        futures = [pool.submit(execute, arg) for arg in args]
        return [future.result(timeout=15) for future in futures]


def _configure(session, gateway, *, capacity=1, status="available"):
    body = Resource(revision=snapshot(session).revision, name="模拟溅射设备", gateway_id=gateway,
                    adapter_id="simulator", instrument_code="magnetron_sputtering", managed=True,
                    capacity=capacity, status=status)
    configure(session, gateway, body)


def _prepare(session, gateway, priority=5):
    spec = material_graph().nodes[0]
    spec.executor.gateway_id = gateway
    execution, version = make_execution(session, WorkflowGraph(nodes=[spec]))
    execution.schedule.dynamic_priority = priority
    session.flush()
    return execution.id, version.id


def _start(session, ids):
    execution_id, version_id = ids
    WorkflowEngine(session, "test-planning").start(
        session.get(Execution, execution_id), session.get(WorkflowVersion, version_id), NOW
    )
    return execution_id


def _advance(session, run_id):
    WorkflowEngine(session, "test-planning").advance(run_id, NOW + timedelta(minutes=1))


def _occupied(session, gateway):
    rows = session.execute(
        select(NodeRun.run_id, ResourceReservation.active_slot)
        .select_from(ResourceReservation)
        .join(NodeAttempt, NodeAttempt.id == ResourceReservation.node_attempt_id)
        .join(NodeRun, NodeRun.id == NodeAttempt.node_run_id)
        .where(ResourceReservation.resource_id == gateway, ResourceReservation.active_slot.is_not(None))
    ).all()
    assert len(rows) == len(dict(rows))
    return dict(rows)


def test_one_slot_cannot_be_claimed_twice_at_start_or_after_release(pg):
    gateway = "test-" + uuid4().hex
    with pg.session_factory.begin() as session:
        _configure(session, gateway)
        pairs = [_prepare(session, gateway) for _ in range(2)]
    run_ids = _race(pg, _start, pairs)

    with pg.session_factory.begin() as session:
        active = _occupied(session, gateway)
        assert list(active.values()) == [1]
        running, = active
        waiting, = set(run_ids) - set(active)
        node = node_run(session, waiting, "magnetron_sputtering")
        assert node.status == "waiting_resource" and node.attempt == 0
        assert session.get(PlanningQueue, node.id).resource_id == gateway
        assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 1
        event = event_for(session, running, "magnetron_sputtering", {"sample": {"ready": True}})
        outcome = WorkflowEngine(session, "test-planning").apply_event(event, NOW + timedelta(seconds=30))
        assert outcome == EventDisposition.APPLIED

    _race(pg, _advance, [waiting, waiting])
    with pg.session_factory() as session:
        assert _occupied(session, gateway) == {waiting: 1}
        assert session.scalar(select(func.count()).select_from(PlanningQueue)) == 0
        assert session.scalar(select(func.count()).select_from(NodeAttempt)) == 2
        assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 2


def test_concurrent_confirmation_applies_the_same_preview_only_once(pg):
    gateway = "test-" + uuid4().hex
    with pg.session_factory.begin() as session:
        _configure(session, gateway)
        for _ in range(3):
            _start(session, _prepare(session, gateway))
    with pg.session_factory() as session:
        board = read_board(session, "live", NOW)
        session.rollback()
        assert len(board["tasks"]) == 2
        urgent = board["tasks"][1]["id"]
        body = Preview(mode="live", revision=board["revision"],
                       overrides=[Override(id=urgent, priority=10, duration=7, deadline=80)])
        _preview(board, body, model=None)
        _save_preview(session, board, body, NOW)
        token = board["token"]
        assert token

    def confirm(session, decision_id):
        try:
            return _apply(session, decision_id, NOW)["applied"]
        except ConflictError as error:
            session.rollback()
            assert "已经应用" in str(error)
            return 0

    assert sorted(_race(pg, confirm, [token, token])) == [0, 2]
    with pg.session_factory() as session:
        assert session.get(PlanningDecision, token).applied_at == NOW
        item = session.get(PlanningQueue, urgent)
        assert (item.position, item.priority, item.duration) == (1, 10, 7)
        assert item.deadline_at == NOW + timedelta(minutes=80)
        assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 1


def test_two_free_slots_admit_only_the_top_two_waiting_runs(pg):
    gateway = "test-" + uuid4().hex
    with pg.session_factory.begin() as session:
        _configure(session, gateway, capacity=2, status="maintenance")
        low, high, urgent, normal = [
            _start(session, _prepare(session, gateway, priority)) for priority in (1, 8, 10, 4)
        ]
        assert session.scalar(select(func.count()).select_from(PlanningQueue)) == 4
        _configure(session, gateway, capacity=2)

    # A low-priority worker may acquire the device lock first. Admission still respects the queue.
    with pg.session_factory.begin() as session:
        _advance(session, low)
        assert not _occupied(session, gateway)
    _race(pg, _advance, [low, high, urgent, normal])
    with pg.session_factory() as session:
        active = _occupied(session, gateway)
        assert set(active) == {urgent, high} and set(active.values()) == {1, 2}
        waiting = session.scalars(select(NodeRun.run_id).join(
            PlanningQueue, PlanningQueue.node_run_id == NodeRun.id
        ))
        assert set(waiting) == {normal, low}
        assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 2


def test_preflight_uses_only_matching_versions_and_preserves_low_volume_node_history(pg):
    from app.workflows.models import WorkflowRun
    from app.workflows.planning_preflight import Preflight, preflight

    graph = material_graph()
    with pg.session_factory.begin() as session:
        execution, version = make_execution(session, graph)
        workflow_id = version.definition_id
        session.add(WorkflowRun(execution_id=execution.id, workflow_version_id=version.id, status="completed"))
        session.flush()
        for node, samples, days in [("magnetron_sputtering", [77] * 962 + [12] * 40, 1),
                                    ("parse", [5, 7, 10, 11, 17], 10)]:
            run = NodeRun(run_id=execution.id, node_id=node, status="completed", attempt=len(samples))
            session.add(run)
            session.flush()
            for index, minutes in enumerate(samples):
                end = NOW - timedelta(days=days) + timedelta(minutes=index)
                session.add(NodeAttempt(node_run_id=run.id, attempt=index + 1, status="completed",
                                        started_at=end - timedelta(minutes=minutes), completed_at=end))
    with pg.session_factory() as session:
        graph.positions.clear()  # Canvas-only movement preserves the semantic version.
        result = preflight(session, Preflight(workflow_id=workflow_id, graph=graph), NOW)
        rows = {row["id"]: row for row in result["nodes"]}
        prep = rows["magnetron_sputtering"]
        assert (prep["samples"], prep["duration"], prep["high_duration"]) == (40, 12, 12)
        parser = rows["parse"]
        assert (parser["samples"], parser["duration"], parser["high_duration"]) == (5, 10, 17)
        assert result["end"] == 82
        graph.nodes[0].executor.gateway_id = "other-gateway"
        changed = preflight(session, Preflight(workflow_id=workflow_id, graph=graph), NOW)
        assert changed["nodes"][0]["samples"] == 0 and changed["end"] == 180
        assert not session.scalar(select(PlanningDecision)) and not session.scalar(select(MessageOutbox))
