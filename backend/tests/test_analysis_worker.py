import asyncio
from datetime import timedelta
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.database import Database
from app.models import utcnow
from app.services.exceptions import ConflictError
from app.workflows.analysis_worker import AnalysisWorker
from app.workflows.api import OperationRequest
from app.workflows.engine import WorkflowEngine
from app.workflows.models import MessageOutbox, NodeAttempt, NodeRun, WorkflowRun
from app.workflows.node_records import node_record_read
from app.workflows.operations import OperationService
from app.workflows.projection import workflow_projection
from app.workflows.results import ResultService
from app.workflows.run_context import read_run_context
from app.workflows.schemas import EventDisposition, MessageEnvelope, WorkflowGraph
from workflow_fixtures import make_execution


@pytest.fixture
def db(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'analysis.db'}")
    database.create_schema()
    yield database
    database.dispose()


def start(db, *, downstream=True):
    nodes = [{"id": "analysis", "type": "inference_analysis", "label": "推理分析",
              "config": {"instruction": "分析各样本的测量值并选择合适的图表"},
              "inputs": {"measurements": {"schema": {}}},
              "input_values": {"measurements": [{"sample": "A", "value": 3}, {"sample": "B", "value": 5}]},
              "outputs": {"result": {"schema": {"type": "object"}}},
              "retry_policy": {"max_attempts": 3}}]
    if downstream:
        nodes.append({"id": "review", "type": "manual_approval", "label": "Review"})
    graph = WorkflowGraph.model_validate({"messaging_version": 2, "nodes": nodes,
        "edges": [{"source": "analysis", "target": "review"}] if downstream else []})
    with db.session_factory.begin() as session:
        execution, version = make_execution(session, graph)
        WorkflowEngine(session).start(execution, version, utcnow())
        node = session.scalar(select(NodeRun).where(NodeRun.run_id == execution.id, NodeRun.node_id == "analysis"))
        return execution.id, node.id


def worker(db, configured=True):
    settings = SimpleNamespace(assistant_base_url="https://model.invalid" if configured else "",
        assistant_model="mock" if configured else "", assistant_api_key=None,
        assistant_database_url=None, assistant_settings_path=None)
    return AnalysisWorker(db, settings)


def output():
    return {"summary": "B 的测量值更高", "visualizations": [{"type": "bar", "title": "样本测量值",
        "source": "/measurements", "x": "sample", "y": ["value"],
        "data": [{"sample": "A", "value": 3}, {"sample": "B", "value": 5}]}]}


def operate(session, node_id, action, attempt=1):
    return OperationService(session).apply(node_id, OperationRequest(
        action=action, request_id=str(uuid4()), actor="test", reason="test", attempt=attempt), utcnow())


def test_analysis_runs_outside_transaction_and_persists_visualizations(db, monkeypatch):
    run_id, node_id = start(db)

    async def analyze(inputs, context, instruction, model):
        assert inputs["measurements"][1]["value"] == 5
        assert context["run_id"] == run_id and "packages" in context
        assert instruction.startswith("分析")
        with db.session_factory.begin() as session:
            node = session.get(NodeRun, node_id)
            assert node.status == "running"
            assert session.scalar(select(MessageOutbox)) is None
            assert workflow_projection(session, run_id)[4]["current_step"] == "analysis"
        return output()

    monkeypatch.setattr("app.workflows.analysis_worker.analyze", analyze)
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        node = session.get(NodeRun, node_id)
        assert node.status == "completed"
        assert json.loads(node.outputs_json)["result"] == output()
        record = node_record_read(session, run_id, node_id)
        assert record["attempts"][0]["outputs"] == {"result": output()}
        assert record["attempts"][0]["config"]["instruction"].startswith("分析")
        assert read_run_context(session, run_id, command_id=record["attempts"][0]["command_id"])["run_id"] == run_id
        assert session.scalar(select(NodeRun).where(NodeRun.node_id == "review")).status == "waiting_approval"


def test_missing_model_is_actionable_and_retry_uses_pinned_inputs(db, monkeypatch):
    run_id, node_id = start(db)
    assert asyncio.run(worker(db, configured=False).run_once())
    with db.session_factory.begin() as session:
        node = session.get(NodeRun, node_id)
        assert node.status == "needs_attention" and "配置" in node.error
        assert session.get(WorkflowRun, run_id).status == "needs_attention"
        assert operate(session, node_id, "retry")["attempt"] == 2
    async def analyze(*args):
        assert args[0]["measurements"][0]["sample"] == "A"
        return output()
    monkeypatch.setattr("app.workflows.analysis_worker.analyze", analyze)
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        assert session.get(NodeRun, node_id).status == "completed"
        assert len(list(session.scalars(select(NodeAttempt)))) == 2
        assert session.scalar(select(MessageOutbox)) is None


def test_pause_stops_claim_and_inflight_completion_does_not_release_downstream(db, monkeypatch):
    run_id, node_id = start(db)
    with db.session_factory.begin() as session:
        WorkflowEngine(session).pause(run_id, utcnow())
    assert not asyncio.run(worker(db).run_once())
    with db.session_factory.begin() as session:
        WorkflowEngine(session).resume(run_id, utcnow())
    async def analyze(*args):
        with db.session_factory.begin() as session:
            WorkflowEngine(session).pause(run_id, utcnow())
        return output()
    monkeypatch.setattr("app.workflows.analysis_worker.analyze", analyze)
    assert asyncio.run(worker(db).run_once())
    with db.session_factory.begin() as session:
        assert session.get(NodeRun, node_id).status == "completed"
        assert session.get(WorkflowRun, run_id).status == "paused"
        assert session.scalar(select(NodeRun).where(NodeRun.node_id == "review")).status == "waiting_dependencies"
        WorkflowEngine(session).resume(run_id, utcnow())
        assert session.scalar(select(NodeRun).where(NodeRun.node_id == "review")).status == "waiting_approval"


def test_workers_claim_once_and_cancel_fences_late_result(db, monkeypatch):
    run_id, node_id = start(db)
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        async def analyze(*args):
            entered.set()
            await release.wait()
            return output()
        monkeypatch.setattr("app.workflows.analysis_worker.analyze", analyze)
        task = asyncio.create_task(worker(db).run_once())
        await asyncio.wait_for(entered.wait(), 3)
        assert not await worker(db).run_once()
        with db.session_factory.begin() as session:
            operate(session, node_id, "cancel")
        release.set()
        assert await task
    asyncio.run(scenario())
    with db.session() as session:
        node = session.get(NodeRun, node_id)
        assert node.status == "cancelled" and node.outputs_json == "{}"
        assert session.get(WorkflowRun, run_id).status == "failed"
        assert session.scalar(select(NodeRun).where(NodeRun.node_id == "review")).status == "skipped"
        assert session.scalar(select(MessageOutbox)) is None


def test_restart_marks_expired_attempt_and_retry_fences_old_owner(db):
    run_id, node_id = start(db)
    first = worker(db)
    claim = first._claim()
    with db.session_factory.begin() as session:
        session.get(NodeAttempt, claim.attempt_id).execution_deadline_at = utcnow() - timedelta(seconds=1)
    restarted = worker(db)
    assert restarted._claim() is None
    with db.session_factory.begin() as session:
        assert session.get(NodeRun, node_id).status == "needs_attention"
        operate(session, node_id, "retry")
    replacement = restarted._claim()
    first._finish(claim, result=output())
    with db.session() as session:
        assert session.get(NodeRun, node_id).status == "running"
        assert session.get(NodeRun, node_id).outputs_json == "{}"
    restarted._finish(replacement, result=output())
    with db.session() as session:
        assert session.get(NodeRun, node_id).status == "completed"


def test_expired_result_is_rejected_without_timeout_monitor(db):
    _, node_id = start(db)
    executor = worker(db)
    claim = executor._claim()
    with db.session_factory.begin() as session:
        session.get(NodeAttempt, claim.attempt_id).execution_deadline_at = utcnow() - timedelta(seconds=1)
    executor._finish(claim, result=output())
    with db.session() as session:
        assert session.get(NodeRun, node_id).status == "needs_attention"
        assert session.get(NodeRun, node_id).outputs_json == "{}"


def test_external_reply_or_upload_cannot_finish_internal_analysis(db):
    run_id, node_id = start(db)
    with db.session_factory.begin() as session:
        attempt = session.scalar(select(NodeAttempt))
        command = MessageEnvelope.model_validate_json(attempt.command_json)
        event = command.model_copy(update={"message_id": str(uuid4()), "message_type": "node.completed",
                                          "payload": {"outputs": {"result": output()}}})
        assert WorkflowEngine(session).apply_event(event, utcnow()) == EventDisposition.QUARANTINED
        with pytest.raises(ConflictError, match="no compatible"):
            ResultService(session).resolve(run_id, "analysis", "analysis", node_id, 1)
        assert session.get(NodeRun, node_id).status == "queued"


def test_failure_is_visible_and_does_not_advance(db, monkeypatch):
    run_id, node_id = start(db)
    async def invalid(*args):
        raise ValueError("private-data")
    monkeypatch.setattr("app.workflows.analysis_worker.analyze", invalid)
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        node = session.get(NodeRun, node_id)
        assert node.status == "needs_attention" and "无效" in node.error and "private" not in node.error
        assert session.scalar(select(NodeRun).where(NodeRun.node_id == "review")).status == "waiting_dependencies"


def test_only_analysis_workflow_finishes_and_expiration_uses_common_engine(db, monkeypatch):
    run_id, node_id = start(db, downstream=False)
    async def analyze(*args):
        return output()
    monkeypatch.setattr("app.workflows.analysis_worker.analyze", analyze)
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        assert session.get(WorkflowRun, run_id).status == "completed"
    second_run, second_node = start(db, downstream=False)
    with db.session_factory.begin() as session:
        assert WorkflowEngine(session).expire(utcnow() + timedelta(minutes=2)) == 1
        assert session.get(NodeRun, second_node).status == "needs_attention"


def test_shutdown_cancels_model_call_and_leaves_actionable_attempt(db, monkeypatch):
    _, node_id = start(db)
    async def scenario():
        entered = asyncio.Event()
        async def analyze(*args):
            entered.set()
            await asyncio.Event().wait()
        monkeypatch.setattr("app.workflows.analysis_worker.analyze", analyze)
        executor = worker(db)
        executor.start()
        await asyncio.wait_for(entered.wait(), 3)
        await asyncio.wait_for(executor.stop(), 3)
        assert executor._runner is None
    asyncio.run(scenario())
    with db.session() as session:
        node = session.get(NodeRun, node_id)
        assert node.status == "needs_attention" and "停止" in node.error


def test_model_selected_output_error_is_actionable(db, monkeypatch):
    from app.services.assistant_model import AssistantOutputError
    _, node_id = start(db)
    message = "推理分析输入和上下文超过 96 KB，请先用解析节点整理需要分析的数据。"
    async def analyze(*args):
        raise AssistantOutputError(message)
    monkeypatch.setattr("app.workflows.analysis_worker.analyze", analyze)
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        assert session.get(NodeRun, node_id).error == message


def test_local_analysis_termination_does_not_require_device_ack_and_fences_result(db):
    from app.workflows.termination import WorkflowTerminationService
    from app.workflows.api import TerminationRequest
    from app.workflows.models import WorkflowVersion
    run_id, node_id = start(db)
    executor = worker(db)
    claim = executor._claim()
    with db.session_factory.begin() as session:
        run = session.get(WorkflowRun, run_id)
        workflow_id = session.get(WorkflowVersion, run.workflow_version_id).definition_id
        terminator = WorkflowTerminationService(session)
        preview = terminator.preview(workflow_id, run_id)
        assert preview["requires_acknowledgement"] is False
        terminator.terminate(workflow_id, run_id, TerminationRequest(
            request_id=str(uuid4()), confirmation_token=preview["confirmation_token"]), utcnow())
    executor._finish(claim, result=output())
    with db.session() as session:
        assert session.get(NodeRun, node_id).status == "cancelled"
        assert session.get(NodeRun, node_id).outputs_json == "{}"
