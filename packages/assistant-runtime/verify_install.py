"""Smoke-test the installed distribution with a mock gateway (optional disposable PostgreSQL)."""
from importlib.metadata import version
import json
import os
from uuid import uuid4

import httpx

from smart_scheduler_assistant import AssistantModel, AssistantRuntime, AssistantStore, ModelSettings
from smart_scheduler_assistant import ReadTool, ReadToolCatalog, StoreNotFoundError


def main():
    calls = []

    def gateway(request):
        body = json.loads(request.content)
        calls.append(body)
        if len(calls) == 1:
            message = {"role": "assistant", "content": None, "tool_calls": [{
                "id": "lookup-1", "type": "function",
                "function": {"name": "get_sample_status", "arguments": "{}"},
            }]}
            reason = "tool_calls"
        else:
            if len(calls) == 2:
                assert body["messages"][-1]["role"] == "tool" and "waiting" in body["messages"][-1]["content"]
            message = {"role": "assistant", "content": '{"answer":"waiting"}'}
            reason = "stop"
        return httpx.Response(200, json={"choices": [{"message": message, "finish_reason": reason}]})

    tools = ReadToolCatalog([ReadTool("get_sample_status", "Read the sample status",
        {"type": "object", "properties": {}, "additionalProperties": False},
        project=lambda facts: facts["status"], read=lambda status, arguments: {"status": status})])
    scope = "verify-install:" + uuid4().hex
    store = AssistantStore(os.getenv("SMART_SCHEDULER_TEST_ASSISTANT_PG_URL", "sqlite:///:memory:"))
    runtime = AssistantRuntime(store, AssistantModel(ModelSettings("http://fixture.invalid/v1", "mock"),
                               transport=httpx.MockTransport(gateway)),
                               lambda facts: tools.bind(facts, allowed=["get_sample_status"]))
    args = dict(system='Return JSON with an "answer" field.', evidence={"status": "waiting"})
    initial = str(uuid4())
    try:
        reply = runtime.ask(scope, "Check XRD", request_id=initial, **args)
        sid = reply["session_id"]
        assert reply["output"] == {"answer": "waiting"} and reply["tool_receipts"][0]["status"] == "succeeded"
        assert runtime.ask(scope, "Check XRD", request_id=initial, **args) == reply and len(calls) == 2
        note = store.remember(scope, sid, "Check XRD calibration")
        runtime.ask(scope, "XRD", session_id=sid, **args)
        assert "Check XRD calibration" in str(calls[2]["messages"])
        store.change_memory_lifecycle(scope, note["id"], "refute", expected_revision=1)
        assert store.list_memories(scope) == []
        try:
            store.read_memory_detail(scope, note["detail_ref"])
        except StoreNotFoundError:
            pass
        else:
            raise AssertionError("withdrawn evidence is still readable")
        assert len(store.history(scope, sid)["turns"]) == 2
        store.forget(scope, sid)
    finally:
        store.close()
    print(f"Installed runtime {version('smart-scheduler-assistant-runtime')} passed the tool, replay and memory checks.")


if __name__ == "__main__":
    main()
