"""Narrow host ports required by the Hermes loop and execution contracts."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any, Protocol, runtime_checkable

from .context import TurnContextManifest
from .execution import (
    AdmittedAction,
    ExecutionCorrelation,
    ExecutionEnvelope,
    ExecutionTarget,
    Observation,
)
from .models import ModelRuntime
from .sessions import SessionRecord
from .types import AssistantReply, ModelStreamEvent, Usage
from .workspace import WorkspaceContextDelta, WorkspaceSnapshot


@runtime_checkable
class ModelPort(Protocol):
    def resolve(self, model_ref: str | None = None) -> ModelRuntime: ...

    async def complete(
        self,
        model_ref: str | None,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> AssistantReply: ...

    def stream(
        self,
        model_ref: str | None,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> AsyncGenerator[ModelStreamEvent, None]: ...


@runtime_checkable
class ToolPort(Protocol):
    def names(self) -> list[str]: ...

    def schemas(self) -> list[dict[str, Any]]: ...

    async def execute(self, name: str, arguments: dict[str, Any]) -> str: ...


@runtime_checkable
class MemoryContextPort(Protocol):
    """Turn-scoped foundation and recalled evidence supplied by the host."""

    async def load_foundation(self) -> dict[str, Any]: ...

    async def recall_context(self, query: str) -> list[dict[str, Any]]: ...


@runtime_checkable
class WorkspaceContextPort(Protocol):
    """Host-owned, async access to immutable workspace observations."""

    async def load_snapshot(self, *, session_id: str) -> WorkspaceSnapshot: ...

    async def discover_for_access(
        self,
        *,
        session_id: str,
        workspace_id: str,
        relative_path: str,
    ) -> WorkspaceContextDelta: ...


@runtime_checkable
class ContextManifestPort(Protocol):
    """Synchronous access to the already-frozen manifest for a session."""

    def current(self, *, session_id: str) -> TurnContextManifest: ...


@runtime_checkable
class SessionPort(Protocol):
    def get(self, session_id: str) -> SessionRecord | None: ...

    def create(
        self,
        session_id: str,
        *,
        model_ref: str,
        system_prompt: str,
        tool_names: list[str],
        tool_schemas: list[dict[str, Any]],
    ) -> SessionRecord: ...

    def get_or_create(
        self,
        session_id: str,
        *,
        model_ref: str,
        system_prompt: str,
        tool_names: list[str],
        tool_schemas: list[dict[str, Any]],
    ) -> SessionRecord: ...

    def save(
        self,
        record: SessionRecord,
        *,
        messages: list[dict[str, Any]],
        turn_count: int,
        usage: Usage | None = None,
    ) -> None: ...

    def switch_model(self, session_id: str, model_ref: str) -> None: ...

    def delete(self, session_id: str) -> bool: ...


@runtime_checkable
class PerceptionPort(Protocol):
    async def observe(
        self,
        correlation: ExecutionCorrelation,
        target: ExecutionTarget,
        *,
        include_screenshot: bool = True,
    ) -> Observation: ...


@runtime_checkable
class ActionPort(Protocol):
    async def execute(
        self,
        action: AdmittedAction,
        *,
        before: Observation | None = None,
    ) -> ExecutionEnvelope: ...


@runtime_checkable
class ExecutionEventPort(Protocol):
    async def publish(self, envelope: ExecutionEnvelope) -> None: ...


__all__ = [
    "ActionPort",
    "ContextManifestPort",
    "ExecutionEventPort",
    "MemoryContextPort",
    "ModelPort",
    "PerceptionPort",
    "SessionPort",
    "ToolPort",
    "WorkspaceContextPort",
]
