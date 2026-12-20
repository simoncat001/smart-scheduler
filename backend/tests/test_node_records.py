import json
from uuid import uuid4

from sqlalchemy import func, select

from app.workflows.models import MessageOutbox, NodeAttempt, WorkflowDefinition
from test_workflow_api import client, database, session, waiting_uploads
from workflow_fixtures import NOW, node_run


def test_node_records_preserve_each_attempt_and_pinned_definition(client, session):
    execution, _ = waiting_uploads(session)
    node = node_run(session, execution.id, "xrd")
    first = session.scalar(select(NodeAttempt).where(NodeAttempt.node_run_id == node.id))
    first.status, first.error, first.completed_at = "failed", "first scan failed", NOW
    first.inputs_json = json.dumps({"sample": {"id": "original"}})
    second_id = str(uuid4())
    session.add(NodeAttempt(node_run_id=node.id, attempt=2, command_id=second_id,
                           command_json=first.command_json, status="completed",
                           inputs_json='{"sample":{"id":"retry"}}', outputs_json='{"result":{"scan":2}}',
                           started_at=NOW, completed_at=NOW))
    node.attempt, node.status = 2, "completed"
    node.outputs_json = '{"result":{"scan":2}}'
    session.commit()
    before = session.scalar(select(func.count()).select_from(MessageOutbox))
    response = client.get(f"/api/v1/executions/{execution.id}/workflow/nodes/{node.id}")
    assert response.status_code == 200
    data = response.json()
    assert data["run_id"] == execution.id and data["node_run_id"] == node.id
    assert [a["attempt"] for a in data["attempts"]] == [1, 2]
    assert data["attempts"][0]["error"] == "first scan failed"
    assert data["attempts"][0]["inputs"]["sample"]["id"] == "original"
    assert data["attempts"][1]["command_id"] == second_id
    assert data["attempts"][1]["outputs"] == {"result": {"scan": 2}}
    assert data["attempts"][1]["completed_at"].endswith("+00:00")
    assert "command_json" not in data["attempts"][0]
    definition = session.get(WorkflowDefinition, data["workflow_id"])
    draft = json.loads(definition.draft_graph_json)
    draft["nodes"][1]["label"] = "Changed after run"
    definition.draft_graph_json = json.dumps(draft)
    session.commit()
    reread = client.get(f"/api/v1/executions/{execution.id}/workflow/nodes/{node.id}").json()
    assert reread["definition"] == data["definition"]
    assert session.scalar(select(func.count()).select_from(MessageOutbox)) == before


def test_node_records_scope_and_unexecuted_nodes(client, session):
    first, _ = waiting_uploads(session)
    second, _ = waiting_uploads(session)
    node = node_run(session, first.id, "parse")
    if node is None:
        from app.workflows.models import NodeRun
        node = session.scalar(select(NodeRun).where(NodeRun.run_id == first.id, NodeRun.attempt == 0))
    assert node is not None
    assert client.get(f"/api/v1/executions/{second.id}/workflow/nodes/{node.id}").status_code == 404
    assert client.get(f"/api/v1/executions/{first.id}/workflow/nodes/missing").status_code == 404
    response = client.get(f"/api/v1/executions/{first.id}/workflow/nodes/{node.id}")
    assert response.status_code == 200
    assert response.json()["attempts"] == []
    assert response.json()["current_attempt"] == 0
