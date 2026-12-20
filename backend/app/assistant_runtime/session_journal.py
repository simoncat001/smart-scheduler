"""Durable identities for accepted turns, derived from smart-desktop's SessionJournal.

The upstream event_uid/payload checksum rule is preserved on SQL rows. The owner
token fences a restarted worker, and the final receipt shares the conversation's
commit. No filesystem lease or database connection spans a model/tool call.
"""
from dataclasses import dataclass
import hashlib
import json
from uuid import uuid4

from sqlalchemy import JSON, BigInteger, Column, Index, MetaData, String, Table, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from .errors import StoreConflictError, StoreNotFoundError


metadata = MetaData()
requests = Table(
    "assistant_turn_requests", metadata,
    Column("scope", String(256), primary_key=True),
    Column("request_id", String(128), primary_key=True),
    Column("fingerprint", String(64), nullable=False),
    Column("session_id", String(36), nullable=False),
    Column("state", String(16), nullable=False),
    Column("owner", String(36)),
    Column("lease_until", BigInteger, nullable=False),
    Column("result", JSON),
    Index("ix_assistant_requests_session", "scope", "session_id", "state"),
)


@dataclass(frozen=True)
class Claim:
    scope: str
    request_id: str
    session_id: str
    owner: str


def _key(scope, request_id):
    return (requests.c.scope == scope) & (requests.c.request_id == request_id)


def claim_request(db, scope, session_id, request_id, request, lease_seconds):
    """Caller serializes claim admissions via the existing conversation row."""
    if not isinstance(request_id, str) or not 1 <= len(request_id) <= 128 or not request_id.strip():
        raise ValueError("request_id 需为非空字符串，最多 128 字符")
    encoded = json.dumps([session_id, request], ensure_ascii=False, sort_keys=True,
                         separators=(",", ":"), allow_nan=False).encode("utf-8")
    fingerprint = hashlib.sha256(encoded).hexdigest()
    pg = db.get_bind().dialect.name == "postgresql"
    now = int(db.scalar(text("SELECT extract(epoch from clock_timestamp())" if pg else "SELECT strftime('%s','now')")))
    insert = pg_insert if pg else sqlite_insert
    key = _key(scope, request_id)
    db.execute(insert(requests).values(scope=scope, request_id=request_id, fingerprint=fingerprint,
                                       session_id=session_id or str(uuid4()), state="pending", lease_until=0)
               .on_conflict_do_nothing(index_elements=["scope", "request_id"]))
    row = db.execute(select(requests).where(key).with_for_update()).mappings().one()
    if row["state"] == "forgotten":
        raise StoreNotFoundError("会话已删除")
    if row["fingerprint"] != fingerprint:
        raise StoreConflictError("同一请求 ID 的内容发生变化")
    if row["state"] == "accepted":
        return None, row["result"]

    if row["owner"] and row["lease_until"] > now:
        raise StoreConflictError("这条请求正在处理，请稍后使用原请求 ID 重试")
    if session_id:
        active = db.scalar(select(requests.c.request_id).where(
            requests.c.scope == scope, requests.c.session_id == session_id, requests.c.request_id != request_id,
            requests.c.state == "pending", requests.c.owner.is_not(None), requests.c.lease_until > now
        ).limit(1))
        if active is not None:
            raise StoreConflictError("会话正在处理其他请求，请稍后重试")
        db.execute(update(requests).where(
            requests.c.scope == scope, requests.c.session_id == session_id, requests.c.request_id != request_id,
            requests.c.state == "pending", requests.c.owner.is_not(None), requests.c.lease_until <= now
        ).values(owner=None, lease_until=0))
    owner = str(uuid4())
    db.execute(update(requests).where(key).values(owner=owner, lease_until=now + lease_seconds))
    return Claim(scope, request_id, row["session_id"], owner), None


def finish_request(db, claim, result):
    changed = db.execute(update(requests).where(_key(claim.scope, claim.request_id), requests.c.owner == claim.owner,
                                                requests.c.state == "pending")
                         .values(state="accepted", owner=None, lease_until=0, result=result))
    if changed.rowcount != 1:
        raise StoreConflictError("请求已被其他工作进程接管，请取回原请求结果")


def release_request(db, claim):
    db.execute(update(requests).where(_key(claim.scope, claim.request_id), requests.c.owner == claim.owner,
                                      requests.c.state == "pending").values(owner=None, lease_until=0))


def forget_session_requests(db, scope, session_id):
    # Retain only a tombstone. Replaying a first turn must not recreate forgotten data.
    db.execute(update(requests).where(requests.c.scope == scope, requests.c.session_id == session_id)
               .values(state="forgotten", fingerprint="", owner=None, lease_until=0, result=None))
