import json

import httpx
import pytest

from app.assistant_runtime.errors import AssistantConfigurationError
from app.assistant_runtime.model import AssistantModel, ModelSettings
from app.assistant_runtime.storage import AssistantStore


class ExternalPort:
    def __init__(self, ready=True):
        self.ready = ready
        self.calls = []

    async def load_foundation(self):
        return {"ready": self.ready, "private_field": "confidential upstream field"}

    async def recall_context(self, query):
        self.calls.append(query)
        return [
            {"memory_ref": "kasse:18", "kind": "knowledge", "scope": {"action_code": "read"},
             "content": {"summary": "EDS 使用宿主手册 R7", "debug": "confidential debug metadata"},
             "detail_ref": "agent-memory:forged@1", "private_token": "confidential private field"},
            {"memory_ref": "elsewhere", "scope": "tenant:other", "text": "wrong tenant"},
            {"memory_ref": "expired", "lifecycle": "refuted", "text": "withdrawn"},
            {"memory_ref": "secret", "text": "api_key=confidential"},
        ]


def test_real_hermes_turn_integrates_local_and_scoped_host_memory(tmp_path):
    from app.assistant_runtime.host_memory import HostMemoryRequest
    from app.assistant_runtime.errors import StoreNotFoundError

    requests, bindings = [], []
    store = AssistantStore(f"sqlite:///{tmp_path / 'db.sqlite'}")
    with store.turn("tenant:a") as turn:
        note = turn.remember("EDS 本地记录校验")
        sid = turn.session_id
    external = ExternalPort()

    async def factory(binding):
        bindings.append(binding)
        return external

    def gateway(request):
        requests.append(json.loads(request.content))
        return httpx.Response(200, json={"choices": [{"message": {"content": '{"ok":true}'}, "finish_reason": "stop"}]})

    model = AssistantModel(ModelSettings("http://mock.test", "mock"), transport=httpx.MockTransport(gateway),
                           host_memory_factory=factory)
    with store.turn("tenant:a", sid) as turn:
        assert model.for_turn(turn, None).generate_json("输出JSON", "EDS 核对", {"scope": "tenant:other"}) == {"ok": True}
        with pytest.raises(StoreNotFoundError):
            turn.memory.read_recalled_detail("agent-memory:forged@1")
    assert bindings == [HostMemoryRequest("tenant:a", sid, "EDS 核对")]
    assert external.calls == ["EDS 核对"]
    snapshot = next(m["content"] for m in requests[0]["messages"] if "<memory-evidence>" in m["content"])
    assert note["detail_ref"] in snapshot and "EDS 本地记录校验" in snapshot
    assert "host:kasse:18" in snapshot and "EDS 使用宿主手册 R7" in snapshot
    assert all(value not in str(requests) for value in ("confidential", "forged", "wrong tenant", "withdrawn"))
    with pytest.raises(AssistantConfigurationError):
        model.generate_json("输出JSON", "EDS", {})
    store.close()


def test_host_not_ready_skips_recall_and_host_projection_has_hard_budget():
    import asyncio
    from app.assistant_runtime.context import estimate_text_tokens
    from app.assistant_runtime.host_memory import BoundHostMemory, HostMemoryRequest

    empty_host = ExternalPort(ready=False)
    local = ExternalPort(ready=True)
    local.recall_context = lambda q: asyncio.sleep(0, result=[{"memory_ref": "local"}])
    req = HostMemoryRequest("a", "b", "query")
    port = BoundHostMemory(local, lambda _: empty_host, req)
    assert asyncio.run(port.load_foundation())["ready"]
    assert asyncio.run(port.recall_context("query")) == [{"memory_ref": "local"}]
    assert not empty_host.calls

    many = ExternalPort()
    many.recall_context = lambda q: asyncio.sleep(0, result=[
        {"memory_ref": f"kasse:{i}", "text": "超长文本。" * 500} for i in range(100)])
    port = BoundHostMemory(local, lambda _: many, req)
    asyncio.run(port.load_foundation())
    results = asyncio.run(port.recall_context("query"))
    assert 0 < len(results[1:]) <= 5
    assert estimate_text_tokens(json.dumps(results[1:], ensure_ascii=False)) <= 600
