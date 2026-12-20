"""Immutable, secret-free references describing one model invocation context."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import dataclass, field, fields, is_dataclass
from datetime import UTC, datetime
from typing import Any


def _require_text(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")


def _require_optional_text(value: str | None, field_name: str) -> None:
    if value is not None:
        _require_text(value, field_name)


def _require_revision(value: int, field_name: str, *, allow_zero: bool = False) -> None:
    minimum = 0 if allow_zero else 1
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{field_name} must be an integer greater than or equal to {minimum}")


def _require_version(value: str | int | None, field_name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise TypeError(f"{field_name} must be a string, integer, or None")
    if isinstance(value, str):
        _require_text(value, field_name)
    elif value < 0:
        raise ValueError(f"{field_name} cannot be negative")


def _require_tuple(value: object, item_type: type[object], field_name: str) -> None:
    if not isinstance(value, tuple):
        raise TypeError(f"{field_name} must be a tuple")
    if not all(isinstance(item, item_type) for item in value):
        raise TypeError(f"{field_name} contains an invalid item")


def _as_utc(value: datetime, field_name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value.astimezone(UTC)


def _canonical_datetime(value: datetime) -> str:
    utc_value = _as_utc(value, "datetime")
    return utc_value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _canonical_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("canonical JSON rejects NaN and Infinity")
        return value
    if isinstance(value, datetime):
        return _canonical_datetime(value)
    if is_dataclass(value) and not isinstance(value, type):
        return {
            item.name: _canonical_value(getattr(value, item.name))
            for item in fields(value)
        }
    if isinstance(value, tuple):
        return [_canonical_value(item) for item in value]
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise TypeError("canonical JSON object keys must be strings")
        return {key: _canonical_value(item) for key, item in value.items()}
    if isinstance(value, list):
        raise TypeError("canonical JSON contract collections must be tuples, not lists")
    raise TypeError(f"unsupported canonical JSON value: {type(value).__name__}")


def canonical_json(value: Any) -> str:
    """Serialize supported values using one deterministic, strict JSON encoding."""

    return json.dumps(
        _canonical_value(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def sha256_checksum(value: Any) -> str:
    """Return the lowercase SHA-256 digest of the canonical JSON representation."""

    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _require_sha256(value: str, field_name: str) -> None:
    _require_text(value, field_name)
    if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
        raise ValueError(f"{field_name} must be a lowercase SHA-256 checksum")


def _require_prefixed_sha256(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not value.startswith("sha256:"):
        raise ValueError(f"{field_name} must be a sha256-prefixed checksum")
    _require_sha256(value[7:], field_name)


@dataclass(frozen=True, slots=True)
class ContextManifestRef:
    manifest_version: str
    manifest_id: str
    manifest_revision: int
    parent_checksum: str | None
    manifest_checksum: str
    captured_at: datetime

    def __post_init__(self) -> None:
        _require_text(self.manifest_version, "manifest_version")
        _require_text(self.manifest_id, "manifest_id")
        _require_revision(self.manifest_revision, "manifest_revision")
        if self.parent_checksum is not None:
            _require_sha256(self.parent_checksum, "parent_checksum")
        _require_sha256(self.manifest_checksum, "manifest_checksum")
        object.__setattr__(self, "captured_at", _as_utc(self.captured_at, "captured_at"))


@dataclass(frozen=True, slots=True)
class PublicContextManifestRef:
    """Manifest lineage visible to the model, without its internal storage ID."""

    manifest_version: str
    manifest_revision: int
    parent_checksum: str | None
    manifest_checksum: str
    captured_at: datetime

    def __post_init__(self) -> None:
        _require_text(self.manifest_version, "manifest_version")
        _require_revision(self.manifest_revision, "manifest_revision")
        if self.parent_checksum is not None:
            _require_sha256(self.parent_checksum, "parent_checksum")
        _require_sha256(self.manifest_checksum, "manifest_checksum")
        object.__setattr__(self, "captured_at", _as_utc(self.captured_at, "captured_at"))


@dataclass(frozen=True, slots=True)
class ContextComponentRef:
    name: str
    version: str | int | None
    checksum: str | None
    source: str
    state: str

    def __post_init__(self) -> None:
        _require_text(self.name, "name")
        _require_version(self.version, "version")
        _require_optional_text(self.checksum, "checksum")
        _require_text(self.source, "source")
        _require_text(self.state, "state")


@dataclass(frozen=True, slots=True)
class ContextArtifactRef:
    """Opaque recoverable body reference; previews and bodies stay outside manifests."""

    artifact_id: str
    sha256: str
    media_type: str
    size_bytes: int
    producer_tool: str

    def __post_init__(self) -> None:
        _require_text(self.artifact_id, "artifact_id")
        _require_prefixed_sha256(self.sha256, "sha256")
        _require_text(self.media_type, "media_type")
        _require_text(self.producer_tool, "producer_tool")
        if (
            isinstance(self.size_bytes, bool)
            or not isinstance(self.size_bytes, int)
            or self.size_bytes < 0
        ):
            raise ValueError("size_bytes must be a non-negative integer")


@dataclass(frozen=True, slots=True)
class ConversationContextRef:
    session_id: str
    context_revision: int
    command_id: str
    turn_id: str
    session_state: str = "ephemeral_turn_adapter"

    def __post_init__(self) -> None:
        _require_text(self.session_id, "session_id")
        _require_revision(self.context_revision, "context_revision", allow_zero=True)
        _require_text(self.command_id, "command_id")
        _require_text(self.turn_id, "turn_id")
        _require_text(self.session_state, "session_state")


@dataclass(frozen=True, slots=True)
class PublicConversationContextRef:
    """Conversation state visible to the model, with all internal IDs removed."""

    session_state: str
    context_revision: int

    def __post_init__(self) -> None:
        _require_text(self.session_state, "session_state")
        _require_revision(self.context_revision, "context_revision", allow_zero=True)


@dataclass(frozen=True, slots=True)
class RuntimeContextRef:
    core_version: str
    backend_version: str
    app_build_ref: str
    model_ref: str
    provider_ref: str
    capability_checksum: str

    def __post_init__(self) -> None:
        for field_name in (
            "core_version",
            "backend_version",
            "app_build_ref",
            "model_ref",
            "provider_ref",
            "capability_checksum",
        ):
            _require_text(getattr(self, field_name), field_name)


@dataclass(frozen=True, slots=True)
class ToolCatalogRef:
    revision: str | int
    schema_checksum: str
    capability_checksum: str
    tool_count: int

    def __post_init__(self) -> None:
        _require_version(self.revision, "revision")
        _require_text(self.schema_checksum, "schema_checksum")
        _require_text(self.capability_checksum, "capability_checksum")
        _require_revision(self.tool_count, "tool_count", allow_zero=True)


@dataclass(frozen=True, slots=True)
class CatalogContextRef:
    revision: str | int
    catalog_checksum: str
    state: str
    active_entries: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _require_version(self.revision, "revision")
        _require_text(self.catalog_checksum, "catalog_checksum")
        _require_text(self.state, "state")
        if not isinstance(self.active_entries, tuple):
            raise TypeError("active_entries must be a tuple")
        for entry in self.active_entries:
            _require_text(entry, "active_entries item")


@dataclass(frozen=True, slots=True)
class StorageStatusRef:
    backend_kind: str
    schema_revision: str | int | None
    is_reachable: bool

    def __post_init__(self) -> None:
        _require_text(self.backend_kind, "backend_kind")
        _require_version(self.schema_revision, "schema_revision")
        if not isinstance(self.is_reachable, bool):
            raise TypeError("is_reachable must be a boolean")


@dataclass(frozen=True, slots=True)
class _ManifestChecksumPayload:
    manifest_version: str
    manifest_revision: int
    parent_checksum: str | None
    conversation: ConversationContextRef
    runtime: RuntimeContextRef
    contexts: tuple[ContextComponentRef, ...]
    tools: ToolCatalogRef
    skills: CatalogContextRef
    mcp: CatalogContextRef
    storage: StorageStatusRef
    artifacts: tuple[ContextArtifactRef, ...]


@dataclass(frozen=True, slots=True)
class PublicView:
    """The complete model-safe projection of a turn context manifest."""

    manifest: PublicContextManifestRef
    conversation: PublicConversationContextRef
    runtime: RuntimeContextRef
    contexts: tuple[ContextComponentRef, ...]
    tools: ToolCatalogRef
    skills: CatalogContextRef
    mcp: CatalogContextRef
    storage: StorageStatusRef
    artifacts: tuple[ContextArtifactRef, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.manifest, PublicContextManifestRef):
            raise TypeError("manifest must be a PublicContextManifestRef")
        if not isinstance(self.conversation, PublicConversationContextRef):
            raise TypeError("conversation must be a PublicConversationContextRef")
        if not isinstance(self.runtime, RuntimeContextRef):
            raise TypeError("runtime must be a RuntimeContextRef")
        _require_tuple(self.contexts, ContextComponentRef, "contexts")
        if not isinstance(self.tools, ToolCatalogRef):
            raise TypeError("tools must be a ToolCatalogRef")
        if not isinstance(self.skills, CatalogContextRef):
            raise TypeError("skills must be a CatalogContextRef")
        if not isinstance(self.mcp, CatalogContextRef):
            raise TypeError("mcp must be a CatalogContextRef")
        if not isinstance(self.storage, StorageStatusRef):
            raise TypeError("storage must be a StorageStatusRef")
        _require_tuple(self.artifacts, ContextArtifactRef, "artifacts")


TurnContextManifestPublicView = PublicView


@dataclass(frozen=True, slots=True)
class TurnContextManifest:
    """Frozen index of the safe context references used by one model step."""

    manifest_version: str
    manifest_id: str
    manifest_revision: int
    parent_checksum: str | None
    captured_at: datetime
    conversation: ConversationContextRef
    runtime: RuntimeContextRef
    contexts: tuple[ContextComponentRef, ...]
    tools: ToolCatalogRef
    skills: CatalogContextRef
    mcp: CatalogContextRef
    storage: StorageStatusRef
    artifacts: tuple[ContextArtifactRef, ...] = ()
    manifest_checksum: str = field(init=False)

    def __post_init__(self) -> None:
        _require_text(self.manifest_version, "manifest_version")
        _require_text(self.manifest_id, "manifest_id")
        _require_revision(self.manifest_revision, "manifest_revision")
        if self.manifest_revision == 1 and self.parent_checksum is not None:
            raise ValueError("revision 1 cannot have a parent_checksum")
        if self.manifest_revision > 1 and self.parent_checksum is None:
            raise ValueError("child revisions require parent_checksum")
        if self.parent_checksum is not None:
            _require_sha256(self.parent_checksum, "parent_checksum")
        object.__setattr__(self, "captured_at", _as_utc(self.captured_at, "captured_at"))
        if not isinstance(self.conversation, ConversationContextRef):
            raise TypeError("conversation must be a ConversationContextRef")
        if not isinstance(self.runtime, RuntimeContextRef):
            raise TypeError("runtime must be a RuntimeContextRef")
        _require_tuple(self.contexts, ContextComponentRef, "contexts")
        if not isinstance(self.tools, ToolCatalogRef):
            raise TypeError("tools must be a ToolCatalogRef")
        if not isinstance(self.skills, CatalogContextRef):
            raise TypeError("skills must be a CatalogContextRef")
        if not isinstance(self.mcp, CatalogContextRef):
            raise TypeError("mcp must be a CatalogContextRef")
        if not isinstance(self.storage, StorageStatusRef):
            raise TypeError("storage must be a StorageStatusRef")
        _require_tuple(self.artifacts, ContextArtifactRef, "artifacts")
        object.__setattr__(self, "manifest_checksum", sha256_checksum(self._checksum_payload()))

    def _checksum_payload(self) -> _ManifestChecksumPayload:
        return _ManifestChecksumPayload(
            manifest_version=self.manifest_version,
            manifest_revision=self.manifest_revision,
            parent_checksum=self.parent_checksum,
            conversation=self.conversation,
            runtime=self.runtime,
            contexts=self.contexts,
            tools=self.tools,
            skills=self.skills,
            mcp=self.mcp,
            storage=self.storage,
            artifacts=self.artifacts,
        )

    def verify_checksum(self) -> bool:
        """Recalculate the digest, useful after loading a persisted representation."""

        return self.manifest_checksum == sha256_checksum(self._checksum_payload())

    def reference(self) -> ContextManifestRef:
        return ContextManifestRef(
            manifest_version=self.manifest_version,
            manifest_id=self.manifest_id,
            manifest_revision=self.manifest_revision,
            parent_checksum=self.parent_checksum,
            manifest_checksum=self.manifest_checksum,
            captured_at=self.captured_at,
        )

    def public_view(self) -> PublicView:
        return PublicView(
            manifest=PublicContextManifestRef(
                manifest_version=self.manifest_version,
                manifest_revision=self.manifest_revision,
                parent_checksum=self.parent_checksum,
                manifest_checksum=self.manifest_checksum,
                captured_at=self.captured_at,
            ),
            conversation=PublicConversationContextRef(
                session_state=self.conversation.session_state,
                context_revision=self.conversation.context_revision,
            ),
            runtime=self.runtime,
            contexts=self.contexts,
            tools=self.tools,
            skills=self.skills,
            mcp=self.mcp,
            storage=self.storage,
            artifacts=self.artifacts,
        )


__all__ = [
    "CatalogContextRef",
    "ContextComponentRef",
    "ContextArtifactRef",
    "ContextManifestRef",
    "ConversationContextRef",
    "PublicView",
    "PublicConversationContextRef",
    "PublicContextManifestRef",
    "RuntimeContextRef",
    "StorageStatusRef",
    "ToolCatalogRef",
    "TurnContextManifest",
    "TurnContextManifestPublicView",
    "canonical_json",
    "sha256_checksum",
]
