"""Embedded queue polling with isolated SQLite and an outbox only."""
import asyncio
from datetime import timedelta

from app.config import KafkaSettings, Settings
from app.workflows import planning_worker
from app.workflows.engine import WorkflowEngine
from app.workflows.models import DeviceResource, NodeRun, PlanningRoute, WorkflowRun
from app.workflows.planning_worker import PlanningWorker
from app.workflows.schemas import WorkflowGraph
from test_workflow_scheduling import database, session
from workflow_fixtures import NOW, event_for, make_execution, node_run, outboxes


def worker(database, enabled=True):
    return PlanningWorker(database, Settings(
        messaging_enabled=enabled, scheduler_enabled=False, kafka=KafkaSettings(topic_prefix="planning-test")
    ))


def test_worker_admits_waiting_node_once_when_maintenance_ends(database, session, monkeypatch):
    monkeypatch.setattr(planning_worker, "utcnow", lambda: NOW)
    session.add(DeviceResource(id="sputter", gateway_id="device-gateway", adapter_id="simulator",
                               capacity=1, enabled=True, simulated=True))
    session.flush()
    route = PlanningRoute(resource_id="sputter", gateway_id="device-gateway", adapter_id="simulator",
                          instrument_code="magnetron_sputtering", name="test", status="maintenance")
    session.add(route)
    execution, version = make_execution(session)
    WorkflowEngine(session).start(execution, version, NOW)
    node = node_run(session, execution.id, "magnetron_sputtering")
    assert node.status == "waiting_resource" and not outboxes(session)
    route.status = "available"
    session.commit()

    instance = worker(database)
    assert asyncio.run(instance.run_once()) == 1
    assert asyncio.run(instance.run_once()) == 0
    session.refresh(node)
    assert node.status == "queued" and node.attempt == 1
    commands = outboxes(session)
    assert len(commands) == 1 and commands[0].topic.startswith("planning-test.")


def test_worker_leaves_compute_retry_delay_to_the_pinned_engine(database, session, monkeypatch):
    graph = WorkflowGraph.model_validate({"nodes": [{
        "id": "parse", "type": "data_parse", "label": "测试解析",
        "config": {"parser_id": "manage_db", "auto_retry": True},
        "retry_policy": {"max_attempts": 2, "delay_seconds": 60},
        "executor": {"kind": "compute", "gateway_id": "test-parser", "adapter_id": "manage_db"},
    }]})
    execution, version = make_execution(session, graph)
    engine = WorkflowEngine(session)
    engine.start(execution, version, NOW)
    engine.apply_event(event_for(session, execution.id, "parse", kind="node.failed",
                                 payload={"error": "temporary"}), NOW)
    node = node_run(session, execution.id, "parse")
    assert node.status == "retry_wait"
    session.commit()
    instance = worker(database)
    for seconds, expected in [(59, 1), (60, 2), (61, 2)]:
        monkeypatch.setattr(planning_worker, "utcnow", lambda: NOW + timedelta(seconds=seconds))
        asyncio.run(instance.run_once())
        session.refresh(node)
        assert node.attempt == expected
        session.commit()
    assert node.status == "queued"


def test_worker_isolates_failed_runs_and_rotates_past_blocked_pages(database, session, monkeypatch, caplog):
    eligible = []
    for status, schedule_state, node_state in [
        ("running", "paused", "waiting_resource"), ("paused", "active", "retry_wait"),
        ("running", "active", "queued"), ("running", "active", "waiting_resource"),
        ("running", "active", "retry_wait"),
    ]:
        execution, version = make_execution(session)
        execution.schedule.status = schedule_state
        session.add(WorkflowRun(execution_id=execution.id, workflow_version_id=version.id, status=status))
        session.flush()
        session.add(NodeRun(run_id=execution.id, node_id="parse", status=node_state))
        if status == "running" and schedule_state == "active" and node_state != "queued":
            eligible.append(execution.id)
            session.add(NodeRun(run_id=execution.id, node_id="second", status=node_state))
    session.commit()
    first, second = sorted(eligible)
    attempts = []

    def advance(engine, run_id, now):
        attempts.append(run_id)
        engine.session.get(WorkflowRun, run_id).status = "paused"
        engine.session.flush()
        if run_id == first:
            raise RuntimeError("driver details must not be logged")

    monkeypatch.setattr(planning_worker, "_BATCH_SIZE", 1)
    monkeypatch.setattr(WorkflowEngine, "advance", advance)
    instance = worker(database)
    assert asyncio.run(instance.run_once()) == 0
    assert asyncio.run(instance.run_once()) == 1
    assert attempts == [first, second]
    assert session.get(WorkflowRun, first).status == "running"
    assert session.get(WorkflowRun, second).status == "paused"
    assert "driver details" not in caplog.text


def test_worker_is_opt_in_and_stops_during_the_poll_delay(database, monkeypatch):
    async def exercise():
        disabled = worker(database, enabled=False)
        disabled.start()
        assert disabled._runner is None and not await disabled.run_once()
        await disabled.stop()
        instance = worker(database)
        ready = asyncio.Event()
        calls = []

        async def run_once():
            calls.append(1)
            ready.set()
            return 32

        monkeypatch.setattr(instance, "run_once", run_once)
        instance.start()
        instance.start()
        await asyncio.wait_for(ready.wait(), timeout=1)
        await asyncio.wait_for(instance.stop(), timeout=1)
        assert instance._runner is None and calls == [1]

    asyncio.run(exercise())
