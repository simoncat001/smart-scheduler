import asyncio

import pytest

from app.assistant_runtime.errors import StoreConflictError, StoreNotFoundError
from app.assistant_runtime.storage import AssistantStore
from app.vendor.hermes_core.ports import MemoryContextPort, SessionPort
from app.vendor.hermes_core.types import Usage


@pytest.fixture
def url(tmp_path):
    return f"sqlite:///{tmp_path / 'assistant.sqlite'}"


def save(turn, question="XRD", answer="要查看数据包"):
    assert isinstance(turn.sessions, SessionPort)
    assert isinstance(turn.memory, MemoryContextPort)
    record = turn.sessions.get_or_create(turn.session_id, model_ref="mock", system_prompt="private-instruction",
                                         tool_names=[], tool_schemas=[])
    turn.sessions.save(record, messages=[*record.messages, {"role": "assistant", "content": "transport-private"}],
                       turn_count=record.turn_count + 1, usage=Usage(2, 3, 5))
    turn.record_turn(question, answer)
    return turn.session_id


def test_history_resume_and_memory_scope(url):
    first = AssistantStore(url)
    with first.turn("user:a", None) as handle:
        sid = save(handle)
        memory = handle.remember("XRD 样品需对照原始数据")
    first.close()
    store = AssistantStore(url)
    with store.turn("user:a", sid) as handle:
        assert handle.sessions.get(sid).usage == Usage(2, 3, 5)
        assert handle.sessions.get(sid).messages[0]["content"] == "transport-private"
        save(handle, "上一轮呢", "已校验")
    assert store.list_sessions("user:a")[0]["turn_count"] == 2
    history = store.history("user:a", sid)
    assert history["turns"] == [{"question": "XRD", "answer": "要查看数据包"}, {"question": "上一轮呢", "answer": "已校验"}]
    assert "private" not in str(history)
    with store.turn("user:a", None) as other:
        assert asyncio.run(other.memory.recall_context("XRD"))[0]["memory_ref"] == memory["id"]
    with store.turn("user:b", None) as outsider:
        assert asyncio.run(outsider.memory.recall_context("XRD")) == []
    with pytest.raises(StoreNotFoundError):
        store.history("user:b", sid)
    with pytest.raises(StoreNotFoundError):
        with store.turn("user:b", sid):
            pytest.fail("cross-scope session exposed")
    with pytest.raises(StoreNotFoundError):
        with store.turn("user:a", "unknown"):
            pytest.fail("caller-selected new session accepted")
    assert store.list_memories("user:b") == []
    store.update_memory("user:a", memory["id"], "EDS 强度")
    with pytest.raises(StoreNotFoundError):
        store.forget_memory("user:b", memory["id"])
    with store.turn("user:a", sid) as handle:
        assert asyncio.run(handle.memory.recall_context("XRD")) == []
        assert asyncio.run(handle.memory.recall_context("EDS"))[0]["text"] == "EDS 强度"
    store.forget_memory("user:a", memory["id"])
    store.remember("user:a", sid, "随会话删除")
    store.forget("user:a", sid)
    assert store.list_memories("user:a") == []
    store.close()


def test_failed_turn_is_atomic_and_concurrent_store_cannot_overwrite(url):
    store, worker = AssistantStore(url), AssistantStore(url)
    with pytest.raises(RuntimeError):
        with store.turn("test") as t:
            save(t)
            t.remember("not committed")
            raise RuntimeError("provider failed")
    assert store.list_sessions("test") == [] and store.list_memories("test") == []
    with store.turn("test") as t:
        sid = save(t)

    with pytest.raises(StoreConflictError):
        with store.turn("test", sid) as first:
            save(first, "lost update", "conflict")
            first.remember("also rolled back")
            with pytest.raises(StoreConflictError):
                with store.turn("test", sid):
                    pytest.fail("concurrent local writer admitted")
            with worker.turn("test", sid) as second:
                save(second, "second writer", "wins")
    assert [t["question"] for t in worker.history("test", sid)["turns"]] == ["XRD", "second writer"]
    assert worker.list_memories("test") == []
    with pytest.raises(StoreConflictError):
        with store.turn("test", sid) as first:
            save(first)
            worker.forget("test", sid)
    assert store.list_sessions("test") == []
    store.close()
    worker.close()
