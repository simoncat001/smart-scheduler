from __future__ import annotations

import copy
import inspect
import json
import threading
from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

ToolHandler = Callable[[dict[str, Any]], Any | Awaitable[Any]]
_CALL_ID: ContextVar[str] = ContextVar("hermes_tool_call_id", default="")
_PARALLEL_CALL: ContextVar[bool] = ContextVar("hermes_parallel_tool_call", default=False)


def current_tool_call_id() -> str:
    return _CALL_ID.get()


def current_tool_parallel_safe() -> bool:
    return _PARALLEL_CALL.get()


@contextmanager
def tool_call_scope(call_id: str, *, parallel_safe: bool | None = None):
    token = _CALL_ID.set(call_id)
    parallel_token = _PARALLEL_CALL.set(parallel_safe) if parallel_safe is not None else None
    try:
        yield
    finally:
        _CALL_ID.reset(token)
        if parallel_token is not None:
            _PARALLEL_CALL.reset(parallel_token)


@dataclass(slots=True)
class ToolOutcome:
    value: Any = None
    error: Exception | None = None


@dataclass(slots=True)
class ToolInvocation:
    """Preparation and finishing belong to the owner; only run may overlap."""

    run: Callable[[], Awaitable[Any]]
    finish: Callable[[ToolOutcome], Awaitable[Any]]


class ToolExecutionError(RuntimeError):
    # A missing or unrecognized classification is never treated as safe.
    side_effect = "unknown"


class ToolNotDispatchedError(ToolExecutionError):
    """A registry rejection that occurred before any tool handler ran."""

    def __init__(self, message: str, *, phase: str) -> None:
        super().__init__(message)
        self.phase = phase


@dataclass(slots=True)
class ToolSpec:
    name: str
    description: str
    input_schema: dict[str, Any]
    handler: ToolHandler
    source: str = "core"
    parallel_safe: bool | None = None
    execution_mode: str | None = None

    def __post_init__(self) -> None:
        if self.parallel_safe is not None and type(self.parallel_safe) is not bool:
            raise ValueError("parallel_safe must be a boolean")
        if self.execution_mode not in (None, "exclusive", "parallel_safe"):
            raise ValueError("unknown tool execution_mode")
        if (self.parallel_safe is not None and self.execution_mode is not None
                and self.parallel_safe != (self.execution_mode == "parallel_safe")):
            raise ValueError("contradictory tool execution declarations")
        if self.execution_mode is None:
            self.execution_mode = "parallel_safe" if self.parallel_safe else "exclusive"
        self.parallel_safe = self.execution_mode == "parallel_safe"

    def openai_schema(self) -> dict[str, Any]:
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.input_schema,
            },
        }


def _json_result(value: Any) -> str:
    if isinstance(value, str):
        return value
    if value is None:
        return ""
    try:
        return json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return str(value)


def _validate_arguments(schema: dict[str, Any], arguments: dict[str, Any]) -> None:
    if not isinstance(arguments, dict):
        raise ToolExecutionError("tool arguments must be an object")
    required = schema.get("required") or []
    missing = [name for name in required if name not in arguments]
    if missing:
        raise ToolExecutionError(f"missing required argument(s): {', '.join(map(str, missing))}")
    if schema.get("additionalProperties") is False:
        allowed = set((schema.get("properties") or {}).keys())
        unknown = sorted(set(arguments) - allowed)
        if unknown:
            raise ToolExecutionError(f"unknown argument(s): {', '.join(unknown)}")


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}
        self._lock = threading.RLock()

    def register(self, spec: ToolSpec, *, replace: bool = False) -> None:
        if not spec.name or not spec.name.replace("_", "").isalnum():
            raise ValueError(f"invalid tool name {spec.name!r}")
        schema = spec.input_schema
        if not isinstance(schema, dict):
            raise ValueError("tool input_schema must be a mapping")
        if schema.get("type") not in (None, "object"):
            raise ValueError("tool input_schema root must be an object")
        with self._lock:
            if spec.name in self._tools and not replace:
                raise ValueError(f"tool {spec.name!r} is already registered")
            self._tools[spec.name] = spec

    def unregister(self, name: str) -> None:
        with self._lock:
            self._tools.pop(name, None)

    def unregister_source(self, source: str) -> None:
        with self._lock:
            names = [name for name, spec in self._tools.items() if spec.source == source]
            for name in names:
                self._tools.pop(name, None)

    def names(self) -> list[str]:
        with self._lock:
            return sorted(self._tools)

    def get(self, name: str) -> ToolSpec | None:
        with self._lock:
            return self._tools.get(name)

    def schemas(self, names: list[str] | tuple[str, ...] | None = None) -> list[dict[str, Any]]:
        selected = set(names) if names is not None else None
        with self._lock:
            specs = [
                spec
                for name, spec in sorted(self._tools.items())
                if selected is None or name in selected
            ]
        return [copy.deepcopy(spec.openai_schema()) for spec in specs]

    async def prepare_call(self, name: str, arguments: dict[str, Any], call_id: str = "") -> ToolInvocation:
        spec = self.get(name)
        if spec is None:
            raise ToolNotDispatchedError(
                f"unknown or unavailable tool {name!r}", phase="tool_lookup"
            )
        try:
            _validate_arguments(spec.input_schema, arguments)
        except ToolExecutionError as exc:
            raise ToolNotDispatchedError(str(exc), phase="invalid_arguments") from exc

        async def guarded(operation):
            try:
                value = operation()
                return await value if inspect.isawaitable(value) else value
            except ToolNotDispatchedError as exc:
                raise ToolExecutionError(str(exc)) from exc
            except ToolExecutionError:
                raise
            except Exception as exc:
                wrapped = ToolExecutionError(f"{type(exc).__name__}: {exc}")
                value = getattr(exc, "side_effect", "unknown")
                wrapped.side_effect = (
                    value if value in {"none", "possible", "unknown"} else "unknown"
                )
                raise wrapped from exc

        prepare = getattr(spec.handler, "prepare_call", None)
        if prepare is not None:
            invocation = await guarded(lambda: prepare(arguments, call_id))
        else:
            async def run():
                return await guarded(lambda: spec.handler(arguments))

            async def finish(outcome):
                if outcome.error is not None:
                    raise outcome.error
                return outcome.value

            invocation = ToolInvocation(run, finish)

        async def run_guarded():
            return await guarded(invocation.run)

        async def finish_guarded(outcome):
            return _json_result(await guarded(lambda: invocation.finish(outcome)))

        return ToolInvocation(run_guarded, finish_guarded)

    async def execute(self, name: str, arguments: dict[str, Any]) -> str:
        invocation = await self.prepare_call(name, arguments, current_tool_call_id())
        try:
            outcome = ToolOutcome(value=await invocation.run())
        except ToolExecutionError as exc:
            outcome = ToolOutcome(error=exc)
        return await invocation.finish(outcome)
