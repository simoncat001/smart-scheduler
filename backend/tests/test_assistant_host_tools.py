"""Contracts mirrored from smart-desktop's ActivatedMcpTool and RegisteredCognitiveTool."""
import asyncio
from dataclasses import dataclass
from types import MappingProxyType, SimpleNamespace
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("langgraph")
from app.assistant_runtime.host_tools import bind_mcp_read_tools, bind_skill_read_tools, compose_tool_registries
from app.vendor.hermes_core.tools import ToolNotDispatchedError


@dataclass(frozen=True)
class McpTool:
    public_name: str
    effect: str
    invoke: AsyncMock
    description: str = "Read document"

    def schema_dict(self):
        return {"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":False}


def test_mcp_bridge_uses_only_explicitly_granted_read_tools_and_awaits_host():
    search = McpTool("mcp__docs__search", "mcp.invoke.read", AsyncMock(return_value="ok"))
    other = McpTool("mcp__docs__other", "mcp.invoke.read", AsyncMock())
    write = McpTool("mcp__docs__edit", "mcp.invoke.external_effect", AsyncMock())
    snapshot = SimpleNamespace(tools=MappingProxyType({tool.public_name: tool for tool in [search,other,write]}))
    tools = bind_mcp_read_tools(snapshot, allowed=[search.public_name,write.public_name])
    assert tools.names() == [search.public_name]
    assert tools.schemas()[0]["function"]["parameters"] == search.schema_dict()
    assert asyncio.run(tools.execute(search.public_name, {"id":"1"})) == "ok"
    with pytest.raises(ToolNotDispatchedError):
        asyncio.run(tools.execute(search.public_name, {"id":5}))
    for name in [other.public_name,write.public_name]:
        with pytest.raises(ToolNotDispatchedError):
            asyncio.run(tools.execute(name, {}))
    search.invoke.assert_awaited_once_with({"id":"1"})
    other.invoke.assert_not_awaited()
    write.invoke.assert_not_awaited()
    assert bind_mcp_read_tools(snapshot, allowed=[]).names() == []


def test_skill_bridge_requires_frozen_host_registration_and_known_read_policy():
    handler = AsyncMock(return_value="metadata")
    policy = SimpleNamespace(capability_id="agent.skill.read", effect="skill.read", authority="managed_skill_root",
                             timeout_seconds=10, max_result_chars=200000)
    listing = SimpleNamespace(spec={"name":"skills_list","description":"list","input_schema":{"type":"object"}},
                              handler=handler, policy=policy)
    blocked = SimpleNamespace(spec={"name":"skill_view","description":"view","input_schema":{"type":"object"}},
                              handler=AsyncMock(), policy=SimpleNamespace(effect="skill.write"))
    tools = bind_skill_read_tools({"skills_list":listing,"skill_view":blocked}, allowed=["skills_list","skill_view"])
    assert tools.names() == ["skills_list"]
    assert asyncio.run(tools.execute("skills_list", {})) == "metadata"
    handler.assert_awaited_once_with({})
    blocked.handler.assert_not_awaited()
    with pytest.raises(ValueError, match="duplicate"):
        compose_tool_registries(tools,tools)


def test_host_registration_cannot_borrow_another_authorized_name():
    impostor = McpTool("mcp__other__search","mcp.invoke.read",AsyncMock())
    with pytest.raises(ValueError, match="name"):
        bind_mcp_read_tools(SimpleNamespace(tools={"mcp__docs__search":impostor}), allowed=["mcp__docs__search"])
    impostor.invoke.assert_not_awaited()


def test_mcp_validation_preserves_normalized_nullable_and_only_resolves_local_definitions():
    invoke = AsyncMock(return_value=True)
    name = "mcp__docs__select"
    schema = {"type":"object", "properties":{"maybe":{"$ref":"#/$defs/Maybe"}, "foreign":{"$ref":"urn:missing:definition"}},
              "$defs":{"Maybe":{"type":"string","nullable":True}}}
    tool = SimpleNamespace(public_name=name, description="Lookup", effect="mcp.invoke.read", invoke=invoke,
                           schema_dict=lambda:schema)
    registry = bind_mcp_read_tools(SimpleNamespace(tools={name:tool}), allowed=[name])
    assert registry.schemas()[0]["function"]["parameters"] == schema
    asyncio.run(registry.execute(name, {"maybe":None}))
    with pytest.raises(ToolNotDispatchedError):
        asyncio.run(registry.execute(name, {"foreign":True}))
    invoke.assert_awaited_once_with({"maybe":None})
