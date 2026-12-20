"""Pure workspace context contracts supplied by a host adapter.

This module intentionally contains no filesystem, process, environment, or Git
access.  A host validates declared roots and translates its observations into
these immutable data transfer objects.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, TypeAlias

from .context import sha256_checksum

EnvironmentVariableSource = Literal[
    "process",
    "dotenv",
    "project_config",
    "system",
    "unknown",
]
WorkspaceState = Literal["bound", "unbound", "unavailable_by_policy"]


def _require_text(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")


def _require_optional_text(value: str | None, field_name: str) -> None:
    if value is not None:
        _require_text(value, field_name)


def _require_non_negative(value: int, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer")


def _require_tuple(value: object, item_type: type[object], field_name: str) -> None:
    if not isinstance(value, tuple):
        raise TypeError(f"{field_name} must be a tuple")
    if not all(isinstance(item, item_type) for item in value):
        raise TypeError(f"{field_name} contains an invalid item")


def _as_utc(value: datetime, field_name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class EnvironmentVariableStatus:
    """Safe environment metadata; values and value-derived data are forbidden."""

    name: str
    source: EnvironmentVariableSource
    is_configured: bool

    def __post_init__(self) -> None:
        _require_text(self.name, "name")
        if self.source not in {
            "process",
            "dotenv",
            "project_config",
            "system",
            "unknown",
        }:
            raise ValueError("source is not a supported environment source")
        if not isinstance(self.is_configured, bool):
            raise TypeError("is_configured must be a boolean")


@dataclass(frozen=True, slots=True)
class GitWorkspaceStatus:
    """Structured, read-only Git facts observed by the host."""

    is_repository: bool
    relative_root: str | None = None
    branch: str | None = None
    head_revision: str | None = None
    upstream: str | None = None
    ahead: int = 0
    behind: int = 0
    staged_file_count: int = 0
    modified_file_count: int = 0
    untracked_file_count: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.is_repository, bool):
            raise TypeError("is_repository must be a boolean")
        for field_name in ("relative_root", "branch", "head_revision", "upstream"):
            _require_optional_text(getattr(self, field_name), field_name)
        for field_name in (
            "ahead",
            "behind",
            "staged_file_count",
            "modified_file_count",
            "untracked_file_count",
        ):
            _require_non_negative(getattr(self, field_name), field_name)
        if not self.is_repository and any(
            (
                self.relative_root,
                self.branch,
                self.head_revision,
                self.upstream,
                self.ahead,
                self.behind,
                self.staged_file_count,
                self.modified_file_count,
                self.untracked_file_count,
            )
        ):
            raise ValueError("non-repository Git status cannot contain repository facts")


@dataclass(frozen=True, slots=True)
class ProjectFact:
    """One bounded project fact, such as a language or declared task identifier."""

    name: str
    value: str
    source: str

    def __post_init__(self) -> None:
        _require_text(self.name, "name")
        _require_text(self.value, "value")
        _require_text(self.source, "source")


@dataclass(frozen=True, slots=True)
class RuleContextRef:
    """Safe reference to a discovered project rule; rule content is not embedded."""

    source: str
    relative_path: str
    scope: str
    priority: int
    checksum: str
    state: str = "loaded"

    def __post_init__(self) -> None:
        for field_name in ("source", "relative_path", "scope", "checksum", "state"):
            _require_text(getattr(self, field_name), field_name)
        _require_non_negative(self.priority, "priority")


@dataclass(frozen=True, slots=True)
class _WorkspaceChecksumPayload:
    state: WorkspaceState
    workspace_id: str | None
    root_label: str | None
    relative_cwd: str | None
    git: GitWorkspaceStatus | None
    project_facts: tuple[ProjectFact, ...]
    environment_variables: tuple[EnvironmentVariableStatus, ...]
    rules_manifest: tuple[RuleContextRef, ...]
    rules_checksum: str | None
    capabilities_checksum: str
    snapshot_revision: int


@dataclass(frozen=True, slots=True)
class WorkspaceSnapshot:
    """Immutable workspace context captured for one session revision."""

    state: WorkspaceState
    workspace_id: str | None
    root_label: str | None
    relative_cwd: str | None
    git: GitWorkspaceStatus | None
    project_facts: tuple[ProjectFact, ...]
    environment_variables: tuple[EnvironmentVariableStatus, ...]
    rules_manifest: tuple[RuleContextRef, ...]
    rules_checksum: str | None
    capabilities_checksum: str
    captured_at: datetime
    snapshot_revision: int
    snapshot_checksum: str = field(init=False)

    def __post_init__(self) -> None:
        if self.state not in {"bound", "unbound", "unavailable_by_policy"}:
            raise ValueError("state is not a supported workspace state")
        _require_text(self.capabilities_checksum, "capabilities_checksum")
        if self.state == "bound":
            for field_name in ("workspace_id", "root_label", "relative_cwd"):
                value = getattr(self, field_name)
                if value is None:
                    raise ValueError(f"bound workspace requires {field_name}")
                _require_text(value, field_name)
            if not isinstance(self.git, GitWorkspaceStatus):
                raise TypeError("bound workspace requires GitWorkspaceStatus")
            if self.rules_checksum is None:
                raise ValueError("bound workspace requires rules_checksum")
            _require_text(self.rules_checksum, "rules_checksum")
        else:
            if any(
                value is not None
                for value in (
                    self.workspace_id,
                    self.root_label,
                    self.relative_cwd,
                    self.git,
                    self.rules_checksum,
                )
            ):
                raise ValueError("unavailable workspace state cannot expose workspace facts")
            if self.project_facts or self.rules_manifest:
                raise ValueError(
                    "unavailable workspace state cannot expose workspace facts or rules"
                )
        _require_tuple(self.project_facts, ProjectFact, "project_facts")
        _require_tuple(
            self.environment_variables,
            EnvironmentVariableStatus,
            "environment_variables",
        )
        _require_tuple(self.rules_manifest, RuleContextRef, "rules_manifest")
        _require_non_negative(self.snapshot_revision, "snapshot_revision")
        if self.snapshot_revision == 0:
            raise ValueError("snapshot_revision must be at least 1")
        object.__setattr__(self, "captured_at", _as_utc(self.captured_at, "captured_at"))
        payload = _WorkspaceChecksumPayload(
            state=self.state,
            workspace_id=self.workspace_id,
            root_label=self.root_label,
            relative_cwd=self.relative_cwd,
            git=self.git,
            project_facts=self.project_facts,
            environment_variables=self.environment_variables,
            rules_manifest=self.rules_manifest,
            rules_checksum=self.rules_checksum,
            capabilities_checksum=self.capabilities_checksum,
            snapshot_revision=self.snapshot_revision,
        )
        object.__setattr__(self, "snapshot_checksum", sha256_checksum(payload))


@dataclass(frozen=True, slots=True)
class WorkspaceContextDelta:
    """New safe context discovered after a path is accessed."""

    workspace_id: str
    base_snapshot_revision: int
    snapshot_revision: int
    relative_path: str
    rules_checksum: str
    captured_at: datetime
    discovered_project_facts: tuple[ProjectFact, ...] = ()
    discovered_rules: tuple[RuleContextRef, ...] = ()

    def __post_init__(self) -> None:
        for field_name in ("workspace_id", "relative_path", "rules_checksum"):
            _require_text(getattr(self, field_name), field_name)
        _require_non_negative(self.base_snapshot_revision, "base_snapshot_revision")
        _require_non_negative(self.snapshot_revision, "snapshot_revision")
        if self.base_snapshot_revision < 1:
            raise ValueError("base_snapshot_revision must be at least 1")
        if self.snapshot_revision <= self.base_snapshot_revision:
            raise ValueError("snapshot_revision must advance base_snapshot_revision")
        _require_tuple(
            self.discovered_project_facts,
            ProjectFact,
            "discovered_project_facts",
        )
        _require_tuple(self.discovered_rules, RuleContextRef, "discovered_rules")
        object.__setattr__(self, "captured_at", _as_utc(self.captured_at, "captured_at"))


WorkspaceDelta: TypeAlias = WorkspaceContextDelta


__all__ = [
    "EnvironmentVariableSource",
    "EnvironmentVariableStatus",
    "GitWorkspaceStatus",
    "ProjectFact",
    "RuleContextRef",
    "WorkspaceContextDelta",
    "WorkspaceDelta",
    "WorkspaceSnapshot",
    "WorkspaceState",
]
