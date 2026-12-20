import asyncio
import json

import pytest

pytest.importorskip("langgraph")
from app.assistant_runtime.tooling import ReadTool, ReadToolCatalog, tool_call_receipts, verify_tool_receipt
from app.vendor.hermes_core import ToolRegistry, ToolSpec
from app.vendor.hermes_core.tools import ToolNotDispatchedError
from app.vendor.hermes_core.types import ToolCall, ToolTrace
from app.workflows.assistant_tools import workflow_tools


def test_tool_catalog_exposes_only_allowed_plugins_and_binds_per_turn_snapshot():
    source = {"records": {"n": {"count": 1}}, "other": "private"}
    invoked = []

    def count(records, arguments):
        invoked.append(list(records))
        record = records[arguments["id"]]
        total = record["count"]
        record["count"] += 1
        return total

    schema = {"type": "object", "properties": {"id": {"type": "string", "minLength": 1}},
              "required": ["id"], "additionalProperties": False}
    plugin = ReadTool("read_count", "Count", schema, lambda snapshot: snapshot["records"], count)
    other = ReadTool("another_tool", "Other", schema, lambda snapshot: snapshot["other"], count)
    catalog = ReadToolCatalog([plugin, other])
    tools = catalog.bind(source, allowed=("read_count",))
    source["records"]["n"]["count"] = 8
    assert tools.names() == ["read_count"]
    assert tools.schemas()[0]["function"]["parameters"] == schema
    for _ in range(2):
        assert json.loads(asyncio.run(tools.execute("read_count", {"id": "n"}))) == 1
    for args in ({"id": 5}, {"id": ""}, {"id": "n", "extra": "no"}):
        with pytest.raises(ToolNotDispatchedError):
            asyncio.run(tools.execute("read_count", args))
    with pytest.raises(ToolNotDispatchedError):
        asyncio.run(tools.execute("another_tool", {"id": "n"}))
    assert invoked == [["n"], ["n"]]
    assert source["records"]["n"]["count"] == 8
    assert json.loads(asyncio.run(catalog.bind(source, allowed=("read_count",)).execute("read_count", {"id":"n"}))) == 8
    with pytest.raises(ValueError, match="duplicate"):
        ReadToolCatalog([plugin, plugin])
    with pytest.raises(ValueError, match="unknown"):
        catalog.bind(source, allowed=("missing",))


def test_schedule_tools_keep_execution_and_draft_scopes_separate():
    run = {"run":{"id":"run", "code":"old"}, "nodes":[], "packages":[]}
    first = workflow_tools(run)
    run["run"]["code"] = "new"
    second = workflow_tools(run)
    assert first.names() == ["get_run_evidence"]
    assert json.loads(asyncio.run(first.execute("get_run_evidence", {"id":"run"})))["record"]["code"] == "old"
    assert json.loads(asyncio.run(second.execute("get_run_evidence", {"id":"run"})))["record"]["code"] == "new"
    draft = workflow_tools({"templates":{"a":{"label":"A"}}, "node_types":{}})
    assert draft.names() == ["get_node_schema", "get_workflow_template"]
    assert json.loads(asyncio.run(draft.execute("get_workflow_template", {"id":"b"}))) == {"found": False, "record": None}


def test_actual_hermes_traces_generate_verifiable_redacted_receipts_for_custom_registries():
    tools = ToolRegistry()
    tools.register(ToolSpec("read", "Read", {"type":"object"}, lambda args:args))
    def trace(name, id_, payload, failed=False):
        return ToolTrace(ToolCall(id_, name, {"value":"SENSITIVE input"}), payload, failed)
    ok = trace("read","call-1","SENSITIVE output")
    bad = trace("read","call-2","invalid", True)
    unavailable = trace("missing","call-3","not available", True)
    receipts = tool_call_receipts([ok,bad,unavailable], tools)
    assert [r["status"] for r in receipts] == ["succeeded","failed","unavailable"]
    assert receipts[0]["call_id"] == "call-1" and receipts[0]["tool"] == "read"
    assert "SENSITIVE" not in json.dumps(receipts)
    assert verify_tool_receipt(receipts[0], ok, tools)
    assert not verify_tool_receipt(receipts[0], trace("read","call-1","different output"), tools)
    assert not verify_tool_receipt({**receipts[0],"call_id":"different"}, ok, tools)


def test_context_tools_overlay_keeps_custom_registry_and_scopes_details_and_history():
    from types import SimpleNamespace
    from app.assistant_runtime.errors import StoreNotFoundError
    from app.assistant_runtime.tooling import bind_context_tools, current_tool_snapshot

    class Memory:
        def read_recalled_detail(self, ref, *, offset=0):
            if ref != "recalled":
                raise StoreNotFoundError("not found")
            return {"detail_ref":ref, "text":"记忆", "offset":offset}

    ordinary = ToolRegistry()
    ordinary.register(ToolSpec("custom", "Custom", {"type":"object"}, lambda args:"ok"))
    turn = SimpleNamespace(turns=[{"question":f"问题 {n}","answer":"完成","other":"SECRET"} for n in range(6)], memory=Memory())
    tools = bind_context_tools(ordinary, turn)
    assert ordinary.names() == ["custom"]
    assert asyncio.run(tools.execute("custom",{})) == "ok"
    history = json.loads(asyncio.run(tools.execute("get_conversation_history",{})))
    assert [row["turn_index"] for row in history["turns"]] == [4,5,6]
    assert "SECRET" not in json.dumps(history)
    selected = json.loads(asyncio.run(tools.execute("get_conversation_history", {"turn_index":2})))
    assert selected["turns"][0]["question"] == "问题 1"
    assert not json.loads(asyncio.run(tools.execute("get_recalled_memory_detail",{"detail_ref":"foreign"})))["found"]
    assert json.loads(asyncio.run(tools.execute("get_recalled_memory_detail",{"detail_ref":"recalled", "offset":1})))["detail"]["offset"] == 1
    names, schemas = current_tool_snapshot([{"function":{"name":"obsolete"}}, {"function":{"name":"custom","description":"other schema"}}], tools.schemas())
    assert names == ["get_conversation_history","get_recalled_memory_detail"]
    assert [s["function"]["name"] for s in schemas] == names
    assert "custom" in current_tool_snapshot(ordinary.schemas(), tools.schemas())[0]
