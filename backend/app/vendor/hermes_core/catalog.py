"""Pure, immutable Skill and MCP catalog contracts.

The host owns discovery, files, network connections, and process lifecycle.  These
contracts only describe the exact snapshot frozen for a model turn.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .context import CatalogContextRef, ToolCatalogRef, sha256_checksum


def _text(value: str, field_name: str) -> str:
    normalized = str(value).strip()
    if not normalized:
        raise ValueError(f"{field_name} must be a non-empty string")
    return normalized


def _checksum(value: str, field_name: str) -> str:
    normalized = _text(value, field_name).lower()
    if normalized.startswith("sha256:"):
        normalized = normalized[7:]
    if len(normalized) != 64 or any(
        character not in "0123456789abcdef" for character in normalized
    ):
        raise ValueError(f"{field_name} must be a SHA-256 checksum")
    return normalized


def _revision(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("catalog revision must be a non-negative integer")
    return value


@dataclass(frozen=True, slots=True)
class SkillCatalogEntry:
    qualified_name: str
    source: str
    state: str
    content_checksum: str
    readiness: str = "ready"
    command: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "qualified_name", _text(self.qualified_name, "qualified_name"))
        object.__setattr__(self, "source", _text(self.source, "source"))
        object.__setattr__(self, "state", _text(self.state, "state"))
        object.__setattr__(
            self,
            "content_checksum",
            _checksum(self.content_checksum, "content_checksum"),
        )
        object.__setattr__(self, "readiness", _text(self.readiness, "readiness"))
        if self.command is not None:
            object.__setattr__(self, "command", _text(self.command, "command"))


@dataclass(frozen=True, slots=True)
class McpToolCatalogEntry:
    public_name: str
    server_name: str
    remote_name: str
    schema_checksum: str
    effect: str
    state: str = "active"

    def __post_init__(self) -> None:
        for field_name in ("public_name", "server_name", "remote_name", "effect", "state"):
            object.__setattr__(self, field_name, _text(getattr(self, field_name), field_name))
        object.__setattr__(
            self,
            "schema_checksum",
            _checksum(self.schema_checksum, "schema_checksum"),
        )


@dataclass(frozen=True, slots=True)
class McpServerCatalogEntry:
    server_name: str
    config_checksum: str
    state: str
    tool_names: tuple[str, ...] = ()
    failure_code: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "server_name", _text(self.server_name, "server_name"))
        object.__setattr__(
            self,
            "config_checksum",
            _checksum(self.config_checksum, "config_checksum"),
        )
        object.__setattr__(self, "state", _text(self.state, "state"))
        if not isinstance(self.tool_names, tuple):
            raise TypeError("tool_names must be a tuple")
        normalized = tuple(sorted({_text(name, "tool_name") for name in self.tool_names}))
        object.__setattr__(self, "tool_names", normalized)
        if self.failure_code is not None:
            object.__setattr__(self, "failure_code", _text(self.failure_code, "failure_code"))


@dataclass(frozen=True, slots=True)
class SkillCatalogSnapshot:
    revision: int
    entries: tuple[SkillCatalogEntry, ...]
    state: str = "ready"
    catalog_checksum: str = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "revision", _revision(self.revision))
        object.__setattr__(self, "state", _text(self.state, "state"))
        if not isinstance(self.entries, tuple) or not all(
            isinstance(entry, SkillCatalogEntry) for entry in self.entries
        ):
            raise TypeError("entries must be a tuple of SkillCatalogEntry")
        ordered = tuple(sorted(self.entries, key=lambda entry: entry.qualified_name))
        names = [entry.qualified_name for entry in ordered]
        if len(names) != len(set(names)):
            raise ValueError("skill catalog contains duplicate qualified names")
        object.__setattr__(self, "entries", ordered)
        object.__setattr__(
            self,
            "catalog_checksum",
            sha256_checksum({"state": self.state, "entries": ordered}),
        )

    def context_ref(self) -> CatalogContextRef:
        active = tuple(entry.qualified_name for entry in self.entries if entry.state == "active")
        return CatalogContextRef(
            revision=self.revision,
            catalog_checksum=self.catalog_checksum,
            state=self.state,
            active_entries=active,
        )


@dataclass(frozen=True, slots=True)
class McpCatalogSnapshot:
    revision: int
    servers: tuple[McpServerCatalogEntry, ...]
    tools: tuple[McpToolCatalogEntry, ...]
    state: str = "ready"
    catalog_checksum: str = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "revision", _revision(self.revision))
        object.__setattr__(self, "state", _text(self.state, "state"))
        if not isinstance(self.servers, tuple) or not all(
            isinstance(entry, McpServerCatalogEntry) for entry in self.servers
        ):
            raise TypeError("servers must be a tuple of McpServerCatalogEntry")
        if not isinstance(self.tools, tuple) or not all(
            isinstance(entry, McpToolCatalogEntry) for entry in self.tools
        ):
            raise TypeError("tools must be a tuple of McpToolCatalogEntry")
        servers = tuple(sorted(self.servers, key=lambda entry: entry.server_name))
        tools = tuple(sorted(self.tools, key=lambda entry: entry.public_name))
        server_names = [entry.server_name for entry in servers]
        tool_names = [entry.public_name for entry in tools]
        if len(server_names) != len(set(server_names)):
            raise ValueError("MCP catalog contains duplicate server names")
        if len(tool_names) != len(set(tool_names)):
            raise ValueError("MCP catalog contains duplicate public tool names")
        object.__setattr__(self, "servers", servers)
        object.__setattr__(self, "tools", tools)
        object.__setattr__(
            self,
            "catalog_checksum",
            sha256_checksum({"state": self.state, "servers": servers, "tools": tools}),
        )

    def context_ref(self) -> CatalogContextRef:
        active = tuple(tool.public_name for tool in self.tools if tool.state == "active")
        return CatalogContextRef(
            revision=self.revision,
            catalog_checksum=self.catalog_checksum,
            state=self.state,
            active_entries=active,
        )


@dataclass(frozen=True, slots=True)
class ToolCatalogSnapshot:
    """Combined host/MCP tool identity frozen after capability pruning."""

    revision: int
    names: tuple[str, ...]
    schema_checksum: str
    capability_checksum: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "revision", _revision(self.revision))
        if self.revision < 1:
            raise ValueError("tool catalog revision must be positive")
        if not isinstance(self.names, tuple):
            raise TypeError("names must be a tuple")
        normalized = tuple(sorted(_text(name, "tool name") for name in self.names))
        if len(normalized) != len(set(normalized)):
            raise ValueError("tool catalog contains duplicate names")
        object.__setattr__(self, "names", normalized)
        object.__setattr__(
            self,
            "schema_checksum",
            _checksum(self.schema_checksum, "schema_checksum"),
        )
        object.__setattr__(
            self,
            "capability_checksum",
            _text(self.capability_checksum, "capability_checksum"),
        )

    def context_ref(self) -> ToolCatalogRef:
        return ToolCatalogRef(
            revision=self.revision,
            schema_checksum=self.schema_checksum,
            capability_checksum=self.capability_checksum,
            tool_count=len(self.names),
        )


__all__ = [
    "McpCatalogSnapshot",
    "McpServerCatalogEntry",
    "McpToolCatalogEntry",
    "SkillCatalogEntry",
    "SkillCatalogSnapshot",
    "ToolCatalogSnapshot",
]
