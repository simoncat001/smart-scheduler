"""A saved workflow's analysis is rendered from durable, input-backed results."""
import asyncio
from copy import deepcopy
import os
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import func, select

from app.config import Settings
from app.database import Database
from app.workflows.analysis_worker import AnalysisWorker
from app.workflows.api import build_workflow_router
from app.workflows.models import MessageOutbox


@pytest.mark.parametrize("backend", ["sqlite", "postgresql"])
def test_saved_analysis_runs_and_history_keep_model_selected_visualization(tmp_path, monkeypatch, backend):
    url = f"sqlite:///{tmp_path / 'analysis-api.db'}"
    if backend == "postgresql":
        url = os.getenv("SMART_SCHEDULER_TEST_POSTGRES_URL")
        if not url:
            pytest.skip("dedicated PostgreSQL test URL not supplied")
    database = Database(url)
    database.create_schema()
    settings = Settings(database_url=str(database.engine.url), scheduler_enabled=False,
                        assistant_base_url="https://model.invalid/v1", assistant_model="mock",
                        assistant_settings_path=str(tmp_path / "absent-settings.json"))
    rows = [{"sample": "A", "hardness": 180}, {"sample": "B", "hardness": 210}]
    evidence = []

    async def generate(_model, _system, instruction, facts):
        evidence.append(deepcopy(facts))
        assert "硬度" in instruction
        return {"summary": "B 的硬度高于 A。", "visualizations": [{
            "type": "bar", "title": "硬度比较", "source": "/inputs/data/rows",
            "x": "sample", "y": ["hardness"],
        }]}

    monkeypatch.setattr("app.services.assistant_model.AssistantModel.generate_json_async", generate)

    def sessions():
        with database.session_factory() as session:
            yield session

    app = FastAPI()
    app.include_router(build_workflow_router(sessions))
    graph = {"schema_version": 1, "messaging_version": 2, "nodes": [{
        "id": "analysis", "type": "inference_analysis", "label": "推理分析",
        "config": {"instruction": "比较样品硬度并选择适合的图表"},
        "inputs": {"data": {"schema": {"type": "object"}}},
        "input_values": {"data": {"rows": rows}},
        "outputs": {"result": {"schema": {"type": "object"}}},
        "retry_policy": {"max_attempts": 3},
    }], "edges": []}
    try:
        with TestClient(app) as client:
            created = client.post("/api/v1/workflows", json={"name": "材料分析", "graph": graph})
            assert created.status_code == 201, created.text
            draft = created.json()
            url = f"/api/v1/workflows/{draft['id']}"
            saved = client.put(url, json={"revision": draft["revision"], "graph": graph})
            assert saved.status_code == 200, saved.text
            revision = saved.json()["revision"]
            published = client.post(url + "/publish", json={"revision": revision})
            assert published.status_code == 201, published.text
            started = client.post(url + "/runs", json={"revision": revision, "request_id": str(uuid4())})
            assert started.status_code == 201, started.text
            run = started.json()
            assert run["runtime"]["nodes"][0]["status"] == "queued"
            assert asyncio.run(AnalysisWorker(database, settings).run_once())

            runtime = client.get(f"/api/v1/executions/{run['run_id']}/workflow").json()
            assert runtime["status"] == "completed", runtime
            node = runtime["nodes"][0]
            result = node["outputs"]["result"]
            assert result["visualizations"][0]["type"] == "bar"
            assert result["visualizations"][0]["data"] == rows
            record_url = f"/api/v1/executions/{run['run_id']}/workflow/nodes/{node['node_run_id']}"
            records = client.get(record_url).json()
            assert records["outputs"]["result"] == result
            assert records["attempts"][0]["outputs"]["result"] == result

            changed = deepcopy(graph)
            changed["nodes"][0]["input_values"]["data"]["rows"][0]["hardness"] = 999
            assert client.put(url, json={"revision": revision, "graph": changed}).status_code == 200
            assert client.get(record_url).json()["outputs"]["result"] == result
            assert len(evidence) == 1
            assert evidence[0]["inputs"]["data"]["rows"] == rows
            assert evidence[0]["context"]["run_id"] == run["run_id"]
            with database.session_factory() as session:
                assert session.scalar(select(func.count()).select_from(MessageOutbox).where(
                    MessageOutbox.envelope_json.contains(run["run_id"]))) == 0
    finally:
        database.dispose()
