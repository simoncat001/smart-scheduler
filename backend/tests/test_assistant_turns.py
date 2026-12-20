import json
import os
from copy import deepcopy
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient

from app.assistant_runtime.model import ModelSettings
from app.config import Settings
from app.main import create_app
from app.services.assistant_model import AssistantModel, get_assistant_model


def test_workflow_scoped_preview_edits_only_the_submitted_canvas(tmp_path):
    snapshots = []

    def gateway(request):
        messages = json.loads(request.content)["messages"]
        snapshot = next(msg["content"].split("\n", 1)[1] for msg in messages
                        if msg["role"] == "system" and msg["content"].startswith("以下 JSON 是本轮快照。"))
        facts = json.loads(snapshot)
        snapshots.append(facts)
        edits = {"template": "ellipsometer", "summary": "创建椭偏仪流程"}
        if facts["base_graph"]["nodes"]:
            edits = {"template": "materials", "summary": "修改实验名称", "upsert_nodes": [
                {"id": "experiment", "type": "instrument_task", "label": "本轮测量"},
            ]}
        return httpx.Response(200, json={"choices": [{"message": {"role": "assistant", "content": json.dumps(edits)},
                                                      "finish_reason": "stop"}]})

    app = create_app(Settings(database_url=f"sqlite:///{tmp_path / 'workflow.db'}", scheduler_enabled=False,
                              assistant_settings_path=str(tmp_path / "assistant-settings.json")))
    app.dependency_overrides[get_assistant_model] = lambda: AssistantModel(
        ModelSettings("http://test.invalid/v1", "fixture"), transport=httpx.MockTransport(gateway))
    base = "/api/v1/workflow-assistant"
    with TestClient(app) as client:
        empty = {"nodes": [], "edges": []}
        first, second = [client.post("/api/v1/workflows", json={"name": name, "graph": empty}).json()
                         for name in ("流程甲", "流程乙")]
        scope = {"scope": "draft:" + first["id"]}
        other = {"scope": "draft:" + second["id"]}
        client.get(base + "/sessions", params=scope)
        saved = client.get("/api/v1/workflows/" + first["id"]).json()
        canvas = client.get("/api/v1/test-flows/ellipsometer").json()["graph"]
        canvas["nodes"][0]["executor"]["gateway_id"] = "custom-instrument"
        canvas["nodes"][1]["runtime_params"] = {"custom_gain": 7}
        canvas["positions"]["experiment"] = {"x": 44, "y": 19}
        submitted = {"workflow_id": first["id"], "request_id": str(uuid4()), "base_graph": canvas, "prompt": "修改名称"}

        for missing in ("workflow_id", "base_graph"):
            assert client.post(base + "/draft", json={k: v for k, v in submitted.items() if k != missing}).status_code == 422
        assert client.post(base + "/draft", json={**submitted, "workflow_id": str(uuid4())}).status_code == 404
        result = client.post(base + "/draft", json=submitted)
        assert result.status_code == 200, result.text
        expected = deepcopy(canvas)
        expected["nodes"][0]["label"] = "本轮测量"
        assert result.json()["graph"] == expected
        assert client.get("/api/v1/workflows/" + first["id"]).json() == saved
        assert client.post(base + "/draft", json=submitted).json() == result.json()
        assert client.post(base + "/draft", json={**submitted, "base_graph": expected}).status_code == 409
        assert len(snapshots) == 1 and snapshots[0]["base_graph"] == canvas

        session_id = result.json()["session_id"]
        path = f"{base}/sessions/{session_id}"
        assert client.get(path, params=scope).status_code == 200
        assert client.get(path, params=other).status_code == 404
        assert client.get(path, params={"scope": "draft"}).status_code == 404
        assert client.get(base + "/sessions", params=other).json()["sessions"] == []
        assert client.post(path + "/memories", params=scope, json={"text": "流程甲专用备注"}).status_code == 200
        assert client.get(base + "/memories", params=other).json()["memories"] == []
        assert client.post(base + "/draft", json={**submitted, "workflow_id": second["id"],
                           "session_id": session_id}).status_code == 404

        # Clearing the canvas in the same session permits a fresh template.
        reset = client.post(base + "/draft", json={**submitted, "session_id": session_id, "request_id": str(uuid4()),
                                                   "base_graph": empty})
        assert reset.status_code == 200, reset.text
        assert reset.json()["graph"]["nodes"][0]["executor"]["gateway_id"] == "ellipsometer-01"
        assert "previous_accepted_edits" not in snapshots[-1]
        client.cookies.clear()
        assert client.get(path, params=scope).status_code == 404
        assert client.get(base + "/memories", params=scope).json()["memories"] == []


def test_tool_turn_resume_recall_rollback_and_forget(tmp_path):
    bodies = []

    def gateway(request):
        body = json.loads(request.content)
        bodies.append(body)
        if len(bodies) == 1:
            assert "get_workflow_template" in [item["function"]["name"] for item in body["tools"]]
            message = {"role": "assistant", "content": None, "tool_calls": [{
                "id": "template-1", "type": "function", "function": {
                    "name": "get_workflow_template", "arguments": '{"id":"materials"}',
                },
            }]}
            reason = "tool_calls"
        else:
            if len(bodies) == 2:
                assert body["messages"][-1]["role"] == "tool"
                assert "nanoindentation" in body["messages"][-1]["content"]
            content = {"template": "materials", "summary": "保留 XRD 和 EDS", "remove_nodes": ["nanoindentation"]}
            if len(bodies) == 4:
                content = {"template": "unknown", "summary": "invalid"}
            message = {"role": "assistant", "content": json.dumps(content, ensure_ascii=False)}
            reason = "stop"
        return httpx.Response(200, json={"choices": [{"message": message, "finish_reason": reason}]})

    settings = Settings(database_url=f"sqlite:///{tmp_path / 'scheduler.db'}", scheduler_enabled=False,
                        assistant_database_url=os.getenv("SMART_SCHEDULER_TEST_ASSISTANT_PG_URL"))
    app = create_app(settings)
    app.dependency_overrides[get_assistant_model] = lambda: AssistantModel(
        ModelSettings("http://test.invalid/v1", "fixture"), transport=httpx.MockTransport(gateway))
    base = "/api/v1/workflow-assistant"
    with TestClient(app) as client:
        assert client.get(base + "/sessions?scope=draft").status_code == 200
        assert client.cookies.get("scheduler_assistant_owner")
        submission = {"prompt": "建立 XRD / EDS 双分支", "request_id": str(uuid4())}
        result = client.post(base + "/draft", json=submission)
        assert result.status_code == 200, result.text
        sid = result.json()["session_id"]
        receipts = result.json()["tool_receipts"]
        assert [(r["tool"], r["status"]) for r in receipts] == [("get_workflow_template", "succeeded")]
        assert client.post(base + "/draft", json=submission).json() == result.json()
        assert client.post(base + "/draft", json={**submission, "prompt": "另一问题"}).status_code == 409
        assert len(bodies) == 2
        assert client.get("/api/v1/workflows").json() == []
        path = base + "/sessions/" + sid
        added = client.post(path + "/memories?scope=draft", json={"text": "XRD 默认采用材料模板"})
        assert added.status_code == 200, added.text
        note_id = added.json()["id"]
        first_cookie = client.cookies.get("scheduler_assistant_owner")
        client.cookies.clear()
        assert client.get(path + "?scope=draft").status_code == 404
        client.cookies.set("scheduler_assistant_owner", first_cookie)
        assert client.get(path + "?scope=execution:another").status_code == 404
        again = client.post(base + "/draft", json={"session_id": sid, "prompt": "XRD 继续修改"})
        assert again.status_code == 200, again.text
        messages = str(bodies[2]["messages"])
        assert "previous_accepted_edits" in messages and "XRD 默认采用材料模板" in messages
        assert client.post(base + "/draft", json={"session_id": sid, "prompt": "错误样例"}).status_code == 502
        turns = client.get(path + "?scope=draft").json()["turns"]
        assert len(turns) == 2 and turns[0]["tool_receipts"] == receipts
        note_path = base + "/memories/" + note_id
        edit = {"text": "EDS 复核", "expected_revision": 1}
        changed = client.patch(note_path + "?scope=draft", json=edit)
        assert changed.status_code == 200, changed.text
        assert client.patch(note_path + "?scope=draft", json=edit).status_code == 409
        ref = changed.json()["detail_ref"]
        detail = base + "/memories/detail"
        assert client.get(detail, params={"scope": "draft", "ref": ref}).json()["text"] == "EDS 复核"
        assert client.get(detail, params={"scope": "execution:other", "ref": ref}).status_code == 404
        assert client.post(note_path + "/lifecycle?scope=draft",
                           json={"action": "refute", "expected_revision": 2}).status_code == 200
        assert client.get(detail, params={"scope": "draft", "ref": ref}).status_code == 404
        audit = client.get(note_path + "/audit?scope=draft").json()["revisions"]
        assert [entry["action"] for entry in audit] == ["remember", "revise", "refute"]
        assert client.delete(base + "/memories/" + note_id + "?scope=draft").status_code == 204
        assert client.get(base + "/memories?scope=draft").json()["memories"] == []
        assert client.delete(path + "?scope=draft").status_code == 204
        assert client.get(path + "?scope=draft").status_code == 404
