"""Scoped explicit conclusions, evidence references and lifecycle policies.

Adapted from smart-desktop 6f1383cc, backend/agent/memory/{memory_conclusion,
memory_prompt_projection,memory_detail_reader,memory_write_lifecycle}.
"""

import hashlib
import json
import re
from datetime import UTC, datetime

from .errors import StoreNotFoundError

_TRAILING = " \t\r\n。.!！；;，,、"


_SECRET_PATTERNS = (
    re.compile(r"""(?i)authorization\s*[:=]\s*bearer\s+[^\s"']+"""),
    re.compile(
        r"""(?ix)["']?(?:api[_ -]?key|access[_ -]?token|client[_ -]?secret|"""
        r"""password|passwd|secret)["']?\s*[:=]\s*(?:["'][^"'\r\n]+["']|[^\s,;&]+)"""
    ),
    re.compile(r"://[^\s/:@]+:[^\s/@]+@"),
    re.compile(r"-----BEGIN (?:[A-Z0-9 ]+ )?PRIVATE KEY-----"),
    re.compile(r"\b(?:sk|rk)-[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"\b(?:ghp|gho|ghu|ghs|github_pat)_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
)


def safe_text(value):
    if not isinstance(value, str):
        return ""
    if any(pattern.search(value) for pattern in _SECRET_PATTERNS):
        return "[REDACTED]"
    return value.strip()


def normalize_assertion(text):
    return " ".join(text.split()).strip(_TRAILING).casefold()


def conclusion_key(scope, text):
    assertion = normalize_assertion(text)
    if not assertion:
        raise ValueError("记忆须包含有效内容")
    payload = {"version": "memory-conclusion.v1", "scope": scope, "kind": "explicit", "assertion": assertion}
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def validate_memory_text(text):
    if not isinstance(text, str) or len(text) > 2000 or not normalize_assertion(text):
        raise ValueError("记忆须为 1 至 2000 字的有效文本")
    if safe_text(text) == "[REDACTED]":
        raise ValueError("记忆包含敏感凭据")
    return text.strip()


def checksum(text):
    return hashlib.sha256(json.dumps({"text": text}, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def evidence_ref(row):
    return f"agent-memory:{row['id']}@{row['revision']}:{checksum(row['text'])}"


def _utc(moment):
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise ValueError("失效时间必须包含时区")
    return moment.astimezone(UTC)


def is_recallable(row, now=None):
    if row.get("lifecycle", "active") != "active":
        return False
    expiry = row.get("expires_at")
    if not expiry:
        return True
    if isinstance(expiry, str):
        expiry = datetime.fromisoformat(expiry)
    return _utc(expiry) > (now or datetime.now(UTC))


def lifecycle_change(row, action, expires_at=None):
    now = datetime.now(UTC)
    if action == "set_expiry":
        if not is_recallable(row, now):
            raise ValueError("只能为有效记忆设置到期时间")
        expiry = _utc(expires_at)
        if expiry <= now:
            raise ValueError("失效时间必须在未来")
        return "active", expiry.isoformat(timespec="microseconds")
    if expires_at is not None:
        raise ValueError("只有 set_expiry 接受失效时间")
    states = {"activate": "active", "archive": "archived", "expire": "expired", "refute": "refuted"}
    if action not in states:
        raise ValueError("未知记忆生命周期操作")
    return states[action], None


def detail_page(rows, detail_ref, *, offset=0, max_chars=800):
    if type(offset) is not int or offset < 0 or type(max_chars) is not int or not 1 <= max_chars <= 2000:
        raise ValueError("记忆分页范围无效")
    for row in rows:
        if not is_recallable(row) or row.get("detail_ref") != detail_ref or evidence_ref(row) != detail_ref:
            continue
        text = safe_text(row["text"])
        if text == "[REDACTED]":
            break
        if offset > len(text):
            raise ValueError("读取位置超过记忆长度")
        end = min(offset + max_chars, len(text))
        return {"memory_ref": row["id"], "detail_ref": detail_ref, "revision": row["revision"],
                "text": text[offset:end], "offset": offset, "next_offset": end if end < len(text) else None}
    raise StoreNotFoundError("记忆引用已失效或不存在")
