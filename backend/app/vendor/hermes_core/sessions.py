from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .types import Usage


def _now() -> str:
    return datetime.now(UTC).isoformat()


@dataclass(slots=True)
class SessionRecord:
    session_id: str
    model_ref: str
    system_prompt: str
    tool_names: list[str]
    tool_schemas: list[dict[str, Any]]
    turn_count: int
    messages: list[dict[str, Any]]
    usage: Usage = field(default_factory=Usage)
    metadata: SessionMetadata | None = None


@dataclass(frozen=True, slots=True)
class SessionMetadata:
    """Host-neutral durable metadata for a stable conversation session.

    Message bodies deliberately do not belong to this contract. A host may
    hydrate ``SessionRecord.messages`` from its authoritative transcript while
    persisting only this small resume/checkpoint record.
    """

    session_key: str
    revision: int
    model_ref: str
    provider_ref: str
    system_prompt_checksum: str
    tool_schema_checksum: str
    workspace_checksum: str
    rules_checksum: str
    capability_checksum: str
    current_manifest_revision: int
    current_manifest_checksum: str
    last_committed_sequence: int
    turn_count: int
    usage: Usage = field(default_factory=Usage)
    skill_catalog_revision: int = 0
    skill_catalog_checksum: str = ""
    mcp_catalog_revision: int = 0
    mcp_catalog_checksum: str = ""

    def __post_init__(self) -> None:
        if not self.session_key.strip():
            raise ValueError("session_key cannot be empty")
        for name in (
            "revision",
            "current_manifest_revision",
            "last_committed_sequence",
            "turn_count",
            "skill_catalog_revision",
            "mcp_catalog_revision",
        ):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} cannot be negative")
        if min(
            self.usage.input_tokens,
            self.usage.output_tokens,
            self.usage.total_tokens,
        ) < 0:
            raise ValueError("usage token counts cannot be negative")
        if self.current_manifest_revision == 0 and self.current_manifest_checksum:
            raise ValueError("manifest checksum requires a positive manifest revision")
        if self.current_manifest_revision > 0 and not self.current_manifest_checksum:
            raise ValueError("positive manifest revision requires a checksum")
        if self.skill_catalog_revision > 0 and not self.skill_catalog_checksum:
            raise ValueError("positive Skill catalog revision requires a checksum")
        if self.mcp_catalog_revision > 0 and not self.mcp_catalog_checksum:
            raise ValueError("positive MCP catalog revision requires a checksum")


def _usage_from_json(value: str | None) -> Usage:
    try:
        loaded = json.loads(value or "{}")
    except (json.JSONDecodeError, TypeError):
        loaded = {}
    if not isinstance(loaded, dict):
        loaded = {}
    return Usage(
        input_tokens=max(0, int(loaded.get("input_tokens") or 0)),
        output_tokens=max(0, int(loaded.get("output_tokens") or 0)),
        total_tokens=max(0, int(loaded.get("total_tokens") or 0)),
    )


def _usage_json(usage: Usage) -> str:
    return json.dumps(
        {
            "input_tokens": usage.input_tokens,
            "output_tokens": usage.output_tokens,
            "total_tokens": usage.total_tokens,
        },
        ensure_ascii=False,
        sort_keys=True,
    )


class SessionStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._initialize()

    def _initialize(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                PRAGMA journal_mode=WAL;
                PRAGMA foreign_keys=ON;
                CREATE TABLE IF NOT EXISTS sessions (
                    session_id TEXT PRIMARY KEY,
                    model_ref TEXT NOT NULL,
                    system_prompt TEXT NOT NULL,
                    tool_names_json TEXT NOT NULL,
                    tool_schemas_json TEXT NOT NULL,
                    usage_json TEXT NOT NULL DEFAULT '{}',
                    turn_count INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS messages (
                    session_id TEXT NOT NULL,
                    sequence INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    PRIMARY KEY (session_id, sequence),
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id)
                        ON DELETE CASCADE
                );
                """
            )
            columns = {
                str(row["name"])
                for row in self._conn.execute("PRAGMA table_info(sessions)").fetchall()
            }
            if "tool_schemas_json" not in columns:
                self._conn.execute(
                    """
                    ALTER TABLE sessions
                    ADD COLUMN tool_schemas_json TEXT NOT NULL DEFAULT '[]'
                    """
                )
            if "usage_json" not in columns:
                self._conn.execute(
                    """
                    ALTER TABLE sessions
                    ADD COLUMN usage_json TEXT NOT NULL DEFAULT '{}'
                    """
                )

    @staticmethod
    def _validate_session_id(session_id: str) -> str:
        value = str(session_id).strip()
        if not value:
            raise ValueError("session_id cannot be empty")
        if len(value) > 256:
            raise ValueError("session_id is too long")
        return value

    def get(self, session_id: str) -> SessionRecord | None:
        session_id = self._validate_session_id(session_id)
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if row is None:
                return None
            message_rows = self._conn.execute(
                """
                SELECT payload_json
                FROM messages
                WHERE session_id = ?
                ORDER BY sequence
                """,
                (session_id,),
            ).fetchall()
        return SessionRecord(
            session_id=session_id,
            model_ref=str(row["model_ref"]),
            system_prompt=str(row["system_prompt"]),
            tool_names=list(json.loads(row["tool_names_json"])),
            tool_schemas=list(json.loads(row["tool_schemas_json"])),
            turn_count=int(row["turn_count"]),
            messages=[json.loads(item["payload_json"]) for item in message_rows],
            usage=_usage_from_json(row["usage_json"]),
        )

    def create(
        self,
        session_id: str,
        *,
        model_ref: str,
        system_prompt: str,
        tool_names: list[str],
        tool_schemas: list[dict[str, Any]],
    ) -> SessionRecord:
        session_id = self._validate_session_id(session_id)
        timestamp = _now()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO sessions (
                    session_id, model_ref, system_prompt, tool_names_json,
                    tool_schemas_json, usage_json,
                    turn_count, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
                """,
                (
                    session_id,
                    model_ref,
                    system_prompt,
                    json.dumps(sorted(set(tool_names)), ensure_ascii=False),
                    json.dumps(tool_schemas, ensure_ascii=False, default=str),
                    _usage_json(Usage()),
                    timestamp,
                    timestamp,
                ),
            )
        return SessionRecord(
            session_id=session_id,
            model_ref=model_ref,
            system_prompt=system_prompt,
            tool_names=sorted(set(tool_names)),
            tool_schemas=list(tool_schemas),
            turn_count=0,
            messages=[],
            usage=Usage(),
        )

    def get_or_create(
        self,
        session_id: str,
        *,
        model_ref: str,
        system_prompt: str,
        tool_names: list[str],
        tool_schemas: list[dict[str, Any]],
    ) -> SessionRecord:
        existing = self.get(session_id)
        if existing is not None:
            return existing
        try:
            return self.create(
                session_id,
                model_ref=model_ref,
                system_prompt=system_prompt,
                tool_names=tool_names,
                tool_schemas=tool_schemas,
            )
        except sqlite3.IntegrityError:
            existing = self.get(session_id)
            if existing is None:  # pragma: no cover - defensive race fallback
                raise
            return existing

    def save(
        self,
        record: SessionRecord,
        *,
        messages: list[dict[str, Any]],
        turn_count: int,
        usage: Usage | None = None,
    ) -> None:
        payloads = [json.dumps(message, ensure_ascii=False, default=str) for message in messages]
        persisted_usage = usage if usage is not None else record.usage
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    UPDATE sessions
                    SET model_ref = ?, turn_count = ?, usage_json = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (
                        record.model_ref,
                        turn_count,
                        _usage_json(persisted_usage),
                        _now(),
                        record.session_id,
                    ),
                )
                self._conn.execute(
                    "DELETE FROM messages WHERE session_id = ?",
                    (record.session_id,),
                )
                self._conn.executemany(
                    """
                    INSERT INTO messages (session_id, sequence, payload_json)
                    VALUES (?, ?, ?)
                    """,
                    [(record.session_id, index, payload) for index, payload in enumerate(payloads)],
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        record.messages = list(messages)
        record.turn_count = turn_count
        record.usage = persisted_usage

    def switch_model(self, session_id: str, model_ref: str) -> None:
        session_id = self._validate_session_id(session_id)
        with self._lock:
            cursor = self._conn.execute(
                """
                UPDATE sessions
                SET model_ref = ?, updated_at = ?
                WHERE session_id = ?
                """,
                (model_ref, _now(), session_id),
            )
            if cursor.rowcount == 0:
                raise KeyError(f"unknown session {session_id!r}")

    def delete(self, session_id: str) -> bool:
        session_id = self._validate_session_id(session_id)
        with self._lock:
            cursor = self._conn.execute("DELETE FROM sessions WHERE session_id = ?", (session_id,))
        return cursor.rowcount > 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()
