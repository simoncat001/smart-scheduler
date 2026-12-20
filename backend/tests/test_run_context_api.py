import asyncio
import json
from uuid import uuid4

from sqlalchemy import select

from app.workflows.models import NodeAttempt, NodeDataPackageLink, WorkflowRunContext
from app.workflows.run_context import capture_run_context
from app.workflows.run_context_worker import ContextWorker
from test_assistant_diagnosis import add_package, diagnose, setup
from test_run_context_worker import settings
from test_workflow_api import waiting_uploads
from workflow_fixtures import command_for, node_run


def test_run_context_is_scoped_frozen_and_visible_in_diagnosis(setup):
    client, sessions, model = setup
    with sessions() as db:
        run, _ = waiting_uploads(db)
        other, _ = waiting_uploads(db)
        add_package(db, other, "NOT_THIS_RUN")
        packet = add_package(db, run, "eds")
        rid, pid, other_id = run.id, packet.id, other.id
        frozen_command = db.scalar(select(NodeAttempt).where(NodeAttempt.node_run_id == node_run(db, rid, "eds").id))
        command_id = frozen_command.command_id
        db.add(NodeDataPackageLink(node_attempt_id=frozen_command.id, data_package_id=pid))
        first = capture_run_context(db, rid)
        assert capture_run_context(db, rid)["revision"] == first["revision"]
        assert first["packages"][0]["id"] == pid
        row = db.get(WorkflowRunContext, rid)
        row.summary, row.summary_revision = "等待下一步", first["revision"]
        db.commit()
    url = f"/api/v1/executions/{rid}/context"
    current = client.get(url).json()
    assert current["summary"] == "等待下一步"
    assert current["summary_status"] == "current"
    assert current["package_count"] == 1
    assert "DO_NOT_SHARE" not in json.dumps(current)
    assert "NOT_THIS_RUN" not in json.dumps(current)
    old = client.get(url, params={"command_id": command_id})
    assert old.status_code == 200 and old.json()["revision"] < current["revision"]
    assert old.json()["package_count"] == 0
    assert client.get(url, params={"package_id": pid}).json() == old.json()
    assert client.get(url, params={"command_id": str(uuid4())}).status_code == 404
    other_url = f"/api/v1/executions/{other_id}/context"
    assert client.get(other_url, params={"command_id": command_id}).status_code == 404
    assert client.get(other_url, params={"package_id": pid}).status_code == 404
    assert diagnose(client, rid).status_code == 200
    assert model.calls[-1]["run_context"]["revision"] == current["revision"]


def test_packet_summary_reaches_next_dispatched_node(setup, monkeypatch):
    client, sessions, _ = setup
    with sessions() as db:
        run, _ = waiting_uploads(db, duplicate=True, serial=True)
        run_id = run.id
        node_id = node_run(db, run_id, "xrd").id
    packet = {"run_id": run_id, "instrument_code": "xrd", "component_id": "xrd-test",
              "node_run_id": node_id, "attempt": 1, "request_id": "raw", "validation_status": "uploaded"}
    upload = client.post("/api/v1/closed-loop/data-packages", json=packet)
    assert upload.status_code == 200, upload.text
    receipt = upload.json()

    async def summarize(_model, _system, _question, evidence):
        assert evidence["packages"][0]["id"] == receipt["data_package"]["id"]
        return {"summary": "XRD 数据包已上传，等待校验。"}

    monkeypatch.setattr("app.workflows.run_context_worker.AssistantModel.generate_json_async", summarize)
    worker = ContextWorker(client.app.state.database, settings("https://model.invalid", "mock"))
    assert asyncio.run(worker.run_once())
    packet.update(request_id="validated", validation_status="validated", scheduler_observation={"xrd_phase": "bcc"})
    validated = client.post("/api/v1/closed-loop/data-packages", json=packet)
    assert validated.status_code == 200, validated.text
    with sessions() as db:
        downstream = command_for(db, run_id, "xrd-second")
    context = client.get(f"/api/v1/executions/{run_id}/context", params={"command_id": downstream.command_id}).json()
    assert context["package_count"] == 2
    assert context["summary"] == "XRD 数据包已上传，等待校验。"
    assert context["revision"] > context["summary_revision"] == receipt["context_revision"]
    assert {p["validation_status"] for p in context["packages"]} == {"uploaded", "validated"}


def test_context_updates_preserve_stored_previous_round(setup):
    client, sessions, _ = setup
    previous = {"run_id": str(uuid4()), "status": "completed", "revision": 5,
                "summary": "Historical round", "summary_revision": 5, "package_count": 0, "packages": []}
    with sessions() as db:
        run, _ = waiting_uploads(db)
        run_id = run.id
        row = db.get(WorkflowRunContext, run_id)
        facts = json.loads(row.facts_json)
        facts["previous_round"] = previous
        row.facts_json = json.dumps(facts)
        original_revision = row.revision
        add_package(db, run, "xrd")
        capture_run_context(db, run_id)
        db.commit()

    response = client.get(f"/api/v1/executions/{run_id}/context")
    assert response.status_code == 200, response.text
    assert response.json()["revision"] == original_revision + 1
    assert response.json()["previous_round"] == previous
