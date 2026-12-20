"""Two-level ownership with isolated persistence and no external equipment."""
from sqlalchemy import func, select
from test_ellipsometer_test_flow import database, session, client
from app.workflows.models import WorkflowDefinition, WorkflowVersion, MessageOutbox
from workflow_fixtures import recorded_queries


def create(client, name='实验流程'):
    graph = client.get('/api/v1/test-flows/ellipsometer').json()['graph']
    response = client.post('/api/v1/workflows', json={'name': name, 'graph': graph})
    assert response.status_code == 201
    return response.json()


def launch(client, draft, key):
    return client.post(f"/api/v1/workflows/{draft['id']}/runs", json={'request_id':key, 'revision':draft['revision']})


def test_empty_draft_can_be_saved_but_only_populated_graph_can_run(client, session):
    empty = {"messaging_version": 2, "nodes": [], "edges": [], "positions": {}}
    created = client.post("/api/v1/workflows", json={"name": "空白草稿", "graph": empty})
    assert created.status_code == 201, created.text
    draft = created.json()
    path = f"/api/v1/workflows/{draft['id']}"
    assert client.get(path).json()["graph"]["nodes"] == []
    summary, = client.get("/api/v1/workflows?summary=true").json()
    assert summary["node_count"] == 0
    for operation in ["validate", "publish"]:
        assert client.post(f"{path}/{operation}", json={"revision": draft["revision"]}).status_code == 400
    assert launch(client, draft, "empty-run").status_code == 400
    assert client.get(path + "/runs").json() == []
    assert client.get(path + "/versions").json() == []
    assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 0

    graph = client.get("/api/v1/test-flows/ellipsometer").json()["graph"]
    saved = client.put(path, json={"revision": draft["revision"], "graph": graph}).json()
    assert client.post(path + "/validate", json={"revision": saved["revision"]}).status_code == 200
    assert client.post(path + "/publish", json={"revision": saved["revision"]}).status_code == 201
    assert launch(client, saved, "populated-run").status_code == 201
    cleared = client.put(path, json={"revision": saved["revision"], "graph": empty})
    assert cleared.status_code == 200 and cleared.json()["graph"]["nodes"] == []


def test_same_workflow_many_runs_and_scoped_lists(client, session):
    a, b = create(client), create(client, '另一个流程')
    first, second = launch(client,a,'a1'), launch(client,a,'a2')
    assert first.status_code == second.status_code == 201
    assert first.json()['run_id'] != second.json()['run_id']
    assert first.json()['workflow_id'] == a['id']
    assert session.scalar(select(func.count()).select_from(WorkflowDefinition)) == 2
    assert session.scalar(select(func.count()).select_from(WorkflowVersion)) == 1
    rows = client.get(f"/api/v1/workflows/{a['id']}/runs").json()
    assert len(rows) == 2 and all(row['workflow_id'] == a['id'] for row in rows)
    assert client.get(f"/api/v1/workflows/{b['id']}/runs").json() == []
    assert client.get(f"/api/v1/workflows/{b['id']}/runs/{first.json()['run_id']}").status_code == 404
    assert len(client.get(f"/api/v1/workflows/{a['id']}/runs?limit=1&offset=1").json()) == 1
    summary = client.get('/api/v1/workflows?summary=true').json()
    assert next(x for x in summary if x['id']==a['id'])['run_count'] == 2
    assert 'graph' not in summary[0]


def test_dashboard_polls_workflow_runs_in_constant_queries(tmp_path):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app
    from app.services.state_projection import StateProjectionService

    app = create_app(Settings(database_url=f"sqlite:///{tmp_path / 'dashboard.db'}", scheduler_enabled=False))
    with TestClient(app) as dashboard, app.state.database.session_factory() as session:
        draft = create(dashboard)
        ids = {launch(dashboard, draft, f"round-{index}").json()["run_id"] for index in range(12)}
        with recorded_queries(session) as startup:
            assert StateProjectionService(session).backfill_from_history() == 0
        with recorded_queries(session) as single:
            latest = dashboard.get("/api/v1/executions?limit=1")
        with recorded_queries(session) as batch:
            response = dashboard.get("/api/v1/executions?status=awaiting_feedback&limit=12")
        assert latest.status_code == response.status_code == 200
        assert len(latest.json()) == 1
        assert {row["workflow_runtime"]["run_id"] for row in response.json()} == ids
        assert len(startup) == 1
        assert 0 < len(single) == len(batch) <= 7


def test_run_list_skips_draft_graph_and_execution_payloads(client, session):
    draft = create(client)
    ids = {launch(client, draft, key).json()["run_id"] for key in ("first", "second")}
    with recorded_queries(session) as queries:
        response = client.get(f"/api/v1/workflows/{draft['id']}/runs")
    assert response.status_code == 200
    assert {row["run_id"] for row in response.json()} == ids
    assert all(row["total_nodes"] == 2 and not row["can_delete"] for row in response.json())
    assert 0 < len(queries) <= 3
    assert all(field not in sql for sql in queries
               for field in ("draft_graph_json", "dispatch_payload", "feedback_observation"))


def test_run_and_node_details_fetch_only_the_pinned_version(client, session):
    draft = create(client)
    run = launch(client, draft, "details").json()
    run_id = run["run_id"]
    with recorded_queries(session) as queries:
        response = client.get(f"/api/v1/workflows/{draft['id']}/runs/{run_id}")
    assert response.status_code == 200
    assert response.json() == run["runtime"]
    assert 0 < len(queries) <= 4
    assert all("draft_graph_json" not in sql for sql in queries)

    node_id = response.json()["nodes"][0]["node_run_id"]
    with recorded_queries(session) as queries:
        record = client.get(f"/api/v1/executions/{run_id}/workflow/nodes/{node_id}")
    assert record.status_code == 200
    assert record.json()["workflow_version_id"] == run["workflow_version_id"]
    assert 0 < len(queries) <= 2


def test_snapshot_revision_and_retry_after_edit(client, session):
    a = create(client)
    original = launch(client,a,'retry').json()
    a['graph']['nodes'][0]['label'] = '新节点名称'
    a['graph']['nodes'][0]['runtime_params'] = {'temperature':42}
    saved = client.put(f"/api/v1/workflows/{a['id']}",json={'revision':a['revision'],'name':'修改后流程','graph':a['graph']})
    assert saved.status_code == 200
    assert saved.json()['name'] == '修改后流程'
    assert launch(client,a,'retry').json()['run_id'] == original['run_id']
    assert launch(client,a,'stale').status_code == 409
    newer = launch(client,saved.json(),'new').json()
    assert newer['runtime']['graph']['nodes'][0]['label'] == '新节点名称'
    assert newer['runtime']['graph']['nodes'][0]['runtime_params']['temperature'] == 42
    old = client.get(f"/api/v1/workflows/{a['id']}/runs/{original['run_id']}").json()
    assert old['graph']['nodes'][0]['label'] != '新节点名称'
    assert launch(client,saved.json(),'retry').status_code == 409
    assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 2


def test_generic_workflow_and_blank_request(client):
    from workflow_fixtures import material_graph
    graph = material_graph().model_dump(mode='json', by_alias=True)
    draft = client.post('/api/v1/workflows',json={'name':'通用流程','graph':graph}).json()
    response = launch(client,draft,'generic')
    assert response.status_code == 201, response.text
    assert launch(client,draft,' ').status_code == 422
    assert client.get('/api/v1/workflows/missing/runs').status_code == 404


def test_instance_completion_pauses_internal_schedule_and_preserves_compact_messages(client, session):
    import json
    from app.models import Execution, Schedule
    from app.workflows.scheduling import WorkflowSchedulingService
    from test_ellipsometer_test_flow import receive, outputs
    from workflow_fixtures import command_for, NOW
    draft=create(client)
    response=launch(client,draft,'finish')
    run_id=response.json()['run_id']
    for node in ['experiment','parse']:
        command=command_for(session,run_id,node)
        receive(session,command,'node.accepted',NOW)
        receive(session,command,'node.started',NOW)
        receive(session,command,'node.completed',NOW,{'outputs':outputs(command)})
    session.flush()
    execution=session.get(Execution,run_id)
    assert session.get(Schedule,execution.schedule_id).status == 'paused'
    assert WorkflowSchedulingService(session,'test').tick(NOW) == []
    context=json.loads(execution.dispatch_payload)
    assert context['wire_protocol'] == 'compact-v1-node-id'


def test_read_only_catalog_and_rejected_start_leave_no_partial_records(client, session):
    draft=create(client)
    for _ in range(2):
        assert client.get('/api/v1/workflows?summary=true').status_code == 200
        assert client.get(f"/api/v1/workflows/{draft['id']}/runs").json() == []
    assert launch(client,{**draft,'revision':99},'reusable-after-reject').status_code == 409
    assert session.scalar(select(func.count()).select_from(MessageOutbox)) == 0
    assert launch(client,draft,'reusable-after-reject').status_code == 201
    other=create(client,'另一个')
    assert launch(client,other,'reusable-after-reject').status_code == 409
