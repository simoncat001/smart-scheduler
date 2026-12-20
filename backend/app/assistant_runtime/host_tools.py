"""Adapt host-owned read grants from smart-desktop 6f1383c to Hermes ToolRegistry.

MCP uses agent/hermes/mcp/{lifecycle,tool_adapter}.py. Skill registration
uses agent/hermes/skills/tool_adapter.py and RegisteredCognitiveTool.
The caller owns activation, connections, grants and the lifetime of the snapshot.
"""

import asyncio
from collections.abc import Iterable, Mapping
from copy import deepcopy
import json

from ..vendor.hermes_core.tools import ToolExecutionError, ToolRegistry, ToolSpec
from .tooling import _ComposedTools, _ValidatedRegistry


def _bound_spec(name, description, schema, invoke, *, source, timeout, max_chars):
    async def call(arguments):
        async with asyncio.timeout(timeout):
            value = await invoke(arguments)
        # Bound the model-visible text before it enters history or produces a receipt.
        text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
        if len(text) > max_chars:
            raise ToolExecutionError("host tool result exceeds its size limit")
        return value

    return ToolSpec(name, description, deepcopy(schema), call, source=source, parallel_safe=False)


def bind_mcp_read_tools(snapshot, *, allowed: Iterable[str]) -> ToolRegistry:
    """Bind allowed public names in an already activated McpTurnSnapshot."""
    granted = frozenset(allowed)
    registry = _ValidatedRegistry()
    for name, tool in snapshot.tools.items():
        if name not in granted or tool.effect != "mcp.invoke.read":
            continue
        if name != tool.public_name or not name.startswith("mcp__"):
            raise ValueError("MCP public name does not match snapshot registration")
        registry.register(_bound_spec(name, tool.description, tool.schema_dict(), tool.invoke,
                                      source="mcp", timeout=300, max_chars=200_000))
    return registry


def bind_skill_read_tools(registered: Mapping, *, allowed: Iterable[str]) -> ToolRegistry:
    """Adapt the upstream skill_read_tools(service) result for its turn-frozen skill catalog."""
    granted = frozenset(allowed) & {"skills_list", "skill_view"}
    registry = _ValidatedRegistry()
    for name, tool in registered.items():
        if name not in granted or tool.policy.effect != "skill.read":
            continue
        policy = tool.policy
        if policy.capability_id != "agent.skill.read" or policy.authority != "managed_skill_root":
            continue
        spec = tool.spec
        if name != spec["name"]:
            raise ValueError("Skill public name does not match registration")
        registry.register(_bound_spec(name, spec["description"], spec["input_schema"], tool.handler,
                                      source="skill", timeout=policy.timeout_seconds, max_chars=policy.max_result_chars))
    return registry


def compose_tool_registries(*registries: ToolRegistry) -> ToolRegistry:
    """Combine non-overlapping turn registries while preserving each owner's dispatch semantics."""
    return _ComposedTools(registries)
