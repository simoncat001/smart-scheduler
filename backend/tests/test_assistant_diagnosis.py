import json
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from app.config import Settings
from app.main import create_app
from app.models import DataPackage, ExecutionFeedbackSnapshot
from app.workflows.models import MessageOutbox, NodeAttempt, NodeDataPackageLink
from test_workflow_api import waiting_uploads
from workflow_fixtures import make_execution, node_run


class RecordingModel:
    def __init__(self):
        self.calls = []
        self.reply = None

    def complete_json(self, system, payload):
        self.calls.append(payload)
        if self.reply is not None:
            return self.reply
        if payload["packages"]:
            node = next(n for n in payload["nodes"] if n["node_id"] == "eds")
            package = payload["packages"][0]
            return {"answer": "请查看 EDS 数据包校验状态。", "evidence_ids": [node["id"], package["id"]]}
        return {"answer": "请核实本轮状态。", "evidence_ids": ["run"]}


@pytest.fixture
def setup(tmp_path):
    from app.services.assistant_model import get_assistant_model

    app = create_app(Settings(database_url=f"sqlite:///{tmp_path / 'diagnosis.db'}", scheduler_enabled=False))
    model = RecordingModel()
    app.dependency_overrides[get_assistant_model] = lambda: model
    with TestClient(app) as client:
        yield client, app.state.database.session_factory, model


def add_package(session, execution, instrument):
    package = DataPackage(execution_id=execution.id, schedule_id=execution.schedule_id, task_id=execution.schedule_id,
                          run_id=execution.id, instrument_code=instrument, instrument_id="device",
                          validation_status="uploaded", note="DO_NOT_SHARE", result_data_json='{"private":1}')
    session.add(package)
    session.flush()
    return package


def diagnose(client, execution_id):
    return client.post(f"/api/v1/executions/{execution_id}/assistant/diagnose", json={"question": "这轮在等什么？"})


def test_run_diagnosis_includes_only_this_runs_evidence(setup):
    client, sessions, model = setup
    with sessions() as session:
        execution, _ = waiting_uploads(session)
        other, _ = waiting_uploads(session)
        add_package(session, other, "FOREIGN_INSTRUMENT")
        package = add_package(session, execution, "eds")
        eds = node_run(session, execution.id, "eds")
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.node_run_id == eds.id))
        session.add(NodeDataPackageLink(node_attempt_id=attempt.id, data_package_id=package.id))
        attempt.error = "DO_NOT_SHARE"
        execution_id, node_id, package_id = execution.id, eds.id, package.id
        before = session.scalar(select(func.count()).select_from(MessageOutbox))
        session.commit()

    response = diagnose(client, execution_id)
    assert response.status_code == 200, response.text
    assert [(r["kind"], r["target_id"]) for r in response.json()["evidence"]] == [
        ("node", node_id), ("package", package_id)]
    payload, = model.calls
    node = next(n for n in payload["nodes"] if n["node_id"] == "eds")
    assert node["attempts"][0]["number"] == 1 and node["attempts"][0]["status"]
    assert "magnetron_sputtering" in node["depends_on"]
    package, = payload["packages"]
    assert package["node_id"] == "eds" and package["validation_status"] == "uploaded"
    body = json.dumps(payload)
    assert all(word not in body for word in ("FOREIGN_INSTRUMENT", "DO_NOT_SHARE", '"private"', "command_json"))
    with sessions() as session:
        assert session.scalar(select(func.count()).select_from(MessageOutbox)) == before


def test_legacy_diagnosis_reads_snapshot_and_handles_missing_execution(setup):
    client, sessions, model = setup
    with sessions() as session:
        execution, _ = make_execution(session)
        execution.dispatch_payload = "{}"
        session.add(ExecutionFeedbackSnapshot(execution_id=execution.id, current_step="eds"))
        session.commit()
        execution_id = execution.id
    response = diagnose(client, execution_id)
    assert response.status_code == 200
    assert model.calls[0]["legacy_feedback"]["current_step"] == "eds"
    assert response.json()["evidence"][0]["target_id"] == execution_id
    assert diagnose(client, str(uuid4())).status_code == 404
    assert len(model.calls) == 1


@pytest.mark.parametrize("bad", [
    {"answer": "异常", "evidence_ids": ["node-outside-run"]},
    {"answer": "异常", "evidence_ids": []},
    {"answer": [], "evidence_ids": ["run"]},
])
def test_diagnosis_rejects_unverifiable_model_output(setup, bad):
    client, sessions, model = setup
    with sessions() as session:
        execution, _ = waiting_uploads(session)
        run_id = execution.id
    model.reply = bad
    assert diagnose(client, run_id).status_code == 502
