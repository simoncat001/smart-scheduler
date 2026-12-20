"""Turn-scoped read tools and receipts derived from Hermes' actual dispatch traces.

Adapted from smart-desktop 6f1383c: agent/turn/turn_tool_registry.py binds
capabilities to a turn, hermes_mcp_host.py scopes host services, and
experiment/instrument_trial_receipts.py correlates results with checksums.
Here the host grants each trusted plugin a projected in-memory snapshot.
"""

from collections.abc import Callable, Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, replace
import hashlib
import json
from typing import Any

from jsonschema import Draft202012Validator, validators
from referencing import Registry
from referencing.exceptions import Unresolvable

from ..vendor.hermes_core.tools import ToolNotDispatchedError, ToolRegistry, ToolSpec
from ..vendor.hermes_core.types import ToolTrace


def _mcp_type(validator, expected, value, schema):
    # Upstream normalize_input_schema translates anyOf [T, null] to type T + nullable.
    if value is None and schema.get("nullable") is True:
        return
    yield from Draft202012Validator.VALIDATORS["type"](validator, expected, value, schema)


_McpValidator = validators.extend(Draft202012Validator, {"type": _mcp_type})


@dataclass(frozen=True)
class ReadTool:
    """A host-installed read operation, its model-facing schema and data projection."""

    name: str
    description: str
    input_schema: dict
    project: Callable[[Mapping], Any]
    read: Callable[[Any, dict], Any]
    parallel_safe: bool = False


class _ValidatedRegistry(ToolRegistry):
    def __init__(self):
        super().__init__()
        self._validators = {}

    def register(self, spec, *, replace=False):
        Draft202012Validator.check_schema(spec.input_schema)
        # An empty resource registry permits local schema references without fetching URLs.
        validator_type = _McpValidator if spec.source == "mcp" else Draft202012Validator
        validator = validator_type(spec.input_schema, registry=Registry())
        super().register(spec, replace=replace)
        self._validators[spec.name] = validator

    async def prepare_call(self, name, arguments, call_id=""):
        validator = self._validators.get(name)
        if validator is None:
            raise ToolNotDispatchedError("tool unavailable in this turn", phase="tool_lookup")
        try:
            valid = validator.is_valid(arguments)
        except Unresolvable:
            raise ToolNotDispatchedError("unresolved reference in tool schema", phase="invalid_arguments") from None
        if not valid:
            raise ToolNotDispatchedError("arguments do not match the tool schema", phase="invalid_arguments")
        return await super().prepare_call(name, arguments, call_id)


class _TurnRegistry(_ValidatedRegistry):
    def __init__(self, declarations, snapshot):
        super().__init__()
        for tool in declarations:
            data = deepcopy(tool.project(snapshot))

            def handler(arguments, *, read=tool.read, projected=data):
                return read(deepcopy(projected), arguments)

            self.register(ToolSpec(tool.name, tool.description, deepcopy(tool.input_schema), handler,
                                   source="snapshot", parallel_safe=tool.parallel_safe))


class ReadToolCatalog:
    """Bind an explicit allowlist before the model runs. Unselected projections never execute."""

    def __init__(self, tools: Iterable[ReadTool]):
        self._tools = {}
        for tool in tools:
            if tool.name in self._tools:
                raise ValueError(f"duplicate read tool {tool.name}")
            Draft202012Validator.check_schema(tool.input_schema)
            self._tools[tool.name] = replace(tool, input_schema=deepcopy(tool.input_schema))

    def bind(self, snapshot: Mapping, *, allowed: Iterable[str]) -> ToolRegistry:
        names = dict.fromkeys(allowed)
        if names.keys() - self._tools.keys():
            raise ValueError("unknown tool in turn allowlist")
        return _TurnRegistry([self._tools[name] for name in names], snapshot)


def _receipt(trace: ToolTrace, registry: ToolRegistry) -> dict[str, str]:
    arguments = json.dumps(trace.call.arguments, sort_keys=True, allow_nan=False,
                           ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    status = "succeeded"
    if trace.is_error:
        status = "failed" if registry.get(trace.call.name) is not None else "unavailable"
    return {
        "call_id": trace.call.id,
        "tool": trace.call.name,
        "status": status,
        "arguments_sha256": hashlib.sha256(arguments).hexdigest(),
        "result_sha256": hashlib.sha256(trace.result.encode("utf-8")).hexdigest(),
    }


def tool_call_receipts(traces: Iterable[ToolTrace], registry: ToolRegistry) -> list[dict[str, str]]:
    """Summarize server-observed dispatches without storing arguments or result text again."""
    return [_receipt(trace, registry) for trace in traces]


def verify_tool_receipt(receipt: Mapping, trace: ToolTrace, registry: ToolRegistry) -> bool:
    """Compare identity, status and both digests to the original Hermes trace."""
    return receipt == _receipt(trace, registry)


_CONTEXT_NAMES = frozenset({"get_conversation_history", "get_recalled_memory_detail"})


def current_tool_snapshot(pinned_schemas, live_schemas):
    """Keep unchanged grants and add the two scoped read capabilities to older conversations."""
    pinned = {schema["function"]["name"]: schema for schema in pinned_schemas}
    schemas = []
    for schema in live_schemas:
        name = schema["function"]["name"]
        if (name in pinned and json.dumps(pinned[name], sort_keys=True) == json.dumps(schema, sort_keys=True)
                or name in _CONTEXT_NAMES and name not in pinned):
            schemas.append(deepcopy(schema))
    return [schema["function"]["name"] for schema in schemas], schemas


class _ComposedTools(ToolRegistry):
    """Route to the owning registry, preserving plugin validation and prepare/finish semantics."""

    def __init__(self, registries):
        super().__init__()
        self._owners = {}
        for registry in registries:
            for name in registry.names():
                if name in self._owners:
                    raise ValueError(f"duplicate tool in turn registry: {name}")
                self._owners[name] = registry

    def names(self):
        return sorted(self._owners)

    def get(self, name):
        registry = self._owners.get(name)
        return registry.get(name) if registry is not None else None

    def schemas(self, names=None):
        selected = self.names() if names is None else sorted(set(names) & self._owners.keys())
        return [schema for name in selected for schema in self._owners[name].schemas([name])]

    async def prepare_call(self, name, arguments, call_id=""):
        if name not in self._owners:
            raise ToolNotDispatchedError("tool unavailable in this turn", phase="tool_lookup")
        return await self._owners[name].prepare_call(name, arguments, call_id)


def bind_context_tools(registry: ToolRegistry, turn) -> ToolRegistry:
    """Bind a turn's authorized history and recalled-detail handles without mutating the host registry."""
    from .context import build_memory_context
    from .errors import StoreNotFoundError

    history = tuple(turn.turns)

    def read_history(_, arguments):
        index = arguments.get("turn_index")
        if index is None:
            indices = range(max(1, len(history) - 2), len(history) + 1)
        else:
            indices = (int(index),) if index <= len(history) else ()
        rows = []
        for index in indices:
            view = build_memory_context("", [history[index - 1]], token_budget=400, recent_turns=1)
            if view["recent_turns"]:
                rows.append({"turn_index": index, **view["recent_turns"][0]})
        return {"total_turns": len(history), "turns": rows}

    def read_detail(_, arguments):
        try:
            detail = turn.memory.read_recalled_detail(arguments["detail_ref"], offset=int(arguments.get("offset", 0)))
        except StoreNotFoundError:
            detail = None
        return {"found": detail is not None, "detail": detail}

    context = ReadToolCatalog([
        ReadTool("get_conversation_history", "读取本会话最近三轮问答，或按序号（从 1 起）查看指定问答的脱敏摘要。",
                 {"type":"object", "properties":{"turn_index":{"type":"integer","minimum":1}},
                  "additionalProperties":False}, lambda _: None, read_history, parallel_safe=True),
        ReadTool("get_recalled_memory_detail", "按本轮记忆召回结果提供的 detail_ref 分页查看备注详情。",
                 {"type":"object","properties":{"detail_ref":{"type":"string","minLength":1,"maxLength":256},
                                                "offset":{"type":"integer","minimum":0}},
                  "required":["detail_ref"],"additionalProperties":False}, lambda _: None, read_detail),
    ])
    return _ComposedTools((registry, context.bind({}, allowed=_CONTEXT_NAMES)))
