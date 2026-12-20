"""Optional bridge to a host-authorized Hermes MemoryContextPort.

The factory binds tenant/project ACLs before returning its port. The upstream
TurnMemoryContextPort already binds its reviewed evidence to a single turn.
External IDs are namespaced, never capabilities for local memory detail tools.
"""

import asyncio
import inspect
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass

from .context import _truncate_summary, estimate_text_tokens
from .memory import is_recallable, safe_text

_OPAQUE_REFERENCE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:/@-]{0,159}")
_TIMEOUT_SECONDS = 3


@dataclass(frozen=True, slots=True)
class HostMemoryRequest:
    """scope and session_id come from the trusted store; query is only search text."""
    scope: str
    session_id: str
    query: str


def _host_evidence(rows, request, budget=600):
    if not isinstance(rows, (tuple, list)):
        return []
    selected, seen = [], set()
    for row in rows[:64]:
        if not isinstance(row, Mapping) or row.get("kind") == "self" or row.get("usage") == "counterexample_only":
            continue
        try:
            active = is_recallable(row)
        except (TypeError, ValueError):
            continue
        if not active:
            continue
        row_scope = row.get("scope")
        if isinstance(row_scope, str) and row_scope != request.scope:
            continue
        # Upstream public scope is a mapping stripped of private IDs. Respect an
        # explicit host scope/session discriminator without exposing scope metadata.
        if isinstance(row_scope, Mapping) and (
            row_scope.get("scope", request.scope) != request.scope or
            row_scope.get("session_id", request.session_id) != request.session_id
        ):
            continue
        ref = safe_text(row.get("memory_ref"))
        if not _OPAQUE_REFERENCE.fullmatch(ref) or "://" in ref or ref in seen:
            continue
        content = row.get("content")
        summary = row.get("text") or row.get("summary")
        if not summary and isinstance(content, Mapping):
            summary = content.get("summary")
        summary = safe_text(summary)
        if not summary or summary == "[REDACTED]":
            continue
        header = {"memory_ref": "host:" + ref, "text": ""}
        for field in ("kind", "verification_level"):
            value = safe_text(row.get(field))
            if re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_-]{0,48}", value):
                header[field] = value
        confidence = row.get("confidence")
        if type(confidence) in (int, float) and 0 <= confidence <= 1:
            header["confidence"] = confidence
        used = estimate_text_tokens(json.dumps([*selected, header], ensure_ascii=False))
        if used >= budget:
            break
        text = _truncate_summary(summary, min(400, budget - used))
        item = {**header, "text": text}
        if text and estimate_text_tokens(json.dumps([*selected, item], ensure_ascii=False)) <= budget:
            selected.append(item)
            seen.add(ref)
        if len(selected) == 5:
            break
    return selected


class BoundHostMemory:
    """Expose local plus host memory through the unmodified Hermes async protocol."""

    def __init__(self, local, factory, request: HostMemoryRequest):
        self.local = local
        self.factory = factory
        self.request = request
        self.host = None

    async def load_foundation(self):
        foundation = await self.local.load_foundation()
        if foundation.get("ready") is not True:
            return foundation
        try:
            async with asyncio.timeout(_TIMEOUT_SECONDS):
                port = self.factory(self.request)
                if inspect.isawaitable(port):
                    port = await port
                ready = await port.load_foundation()
                self.host = port if ready.get("ready") is True else None
        except Exception:
            # Optional sources can fail without leaking connector exceptions or
            # suppressing evidence already available in the local store.
            self.host = None
        return {**foundation, "host_memory_status": "ready" if self.host else "unavailable"}

    async def _recall_host(self):
        if self.host is None:
            return []
        try:
            async with asyncio.timeout(_TIMEOUT_SECONDS):
                rows = await self.host.recall_context(self.request.query)
                return _host_evidence(rows, self.request)
        except Exception:
            return []

    async def recall_context(self, query):
        local, host = await asyncio.gather(self.local.recall_context(query), self._recall_host())
        return [*local, *host]
