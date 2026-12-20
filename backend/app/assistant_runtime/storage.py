"""Host persistence for Hermes. Model calls do not hold transactions or pool connections."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict
from datetime import UTC, datetime
from threading import Lock
from uuid import uuid4

from sqlalchemy import JSON, ForeignKey, Integer, String, Text, and_, create_engine, delete, event, func, insert, select, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, aliased, mapped_column
from sqlalchemy.pool import StaticPool

from . import memory, session_journal
from .context import build_note_context
from .errors import StoreConflictError, StoreNotFoundError
from ..vendor.hermes_core.sessions import SessionMetadata, SessionRecord
from ..vendor.hermes_core.types import Usage


class _Base(DeclarativeBase):
    pass


class _Conversation(_Base):
    __tablename__ = "assistant_sessions"

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope: Mapped[str] = mapped_column(String(256), index=True)
    revision: Mapped[int] = mapped_column(Integer)
    state: Mapped[dict | None] = mapped_column(JSON)
    turns: Mapped[list] = mapped_column(JSON)
    turn_count: Mapped[int] = mapped_column(Integer)
    updated_at: Mapped[str] = mapped_column(String(40))


class _Memory(_Base):
    __tablename__ = "assistant_memories"

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    session_id: Mapped[str] = mapped_column(ForeignKey("assistant_sessions.id", ondelete="CASCADE"), index=True)
    text: Mapped[str] = mapped_column(Text)
    updated_at: Mapped[str] = mapped_column(String(40))


class _MemoryRevision(_Base):
    """Append-only mutation metadata. Forgetting the parent erases its audit as well."""
    __tablename__ = "assistant_memory_revisions"

    memory_id: Mapped[str] = mapped_column(ForeignKey("assistant_memories.id", ondelete="CASCADE"), primary_key=True)
    revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    action: Mapped[str] = mapped_column(String(20))
    lifecycle: Mapped[str] = mapped_column(String(20))
    expires_at: Mapped[str | None] = mapped_column(String(40))
    checksum: Mapped[str] = mapped_column(String(64))
    recorded_at: Mapped[str] = mapped_column(String(40))


def _now():
    return datetime.now(UTC).isoformat(timespec="microseconds")


def _revision_values(note, action):
    return {"memory_id": note["id"], "revision": note["revision"], "action": action, "lifecycle": note["lifecycle"],
            "expires_at": note["expires_at"], "checksum": memory.checksum(note["text"]), "recorded_at": note["updated_at"]}


def _record(state):
    if not state:
        return None
    data = dict(state)
    data["usage"] = Usage(**data["usage"])
    metadata = data.get("metadata")
    if metadata:
        data["metadata"] = SessionMetadata(**{**metadata, "usage": Usage(**metadata["usage"])})
    return SessionRecord(**data)


class _TurnMemory:
    def __init__(self, load_notes, detail_reader):
        self._load_notes = load_notes
        self._detail_reader = detail_reader
        self._remaining_chars = 2000
        self._delivered_refs = set()

    async def load_foundation(self):
        return {"ready": True, "manual_revision": 1, "manual_source_name": "scoped conversation"}

    async def recall_context(self, query):
        projected = build_note_context(query, self._load_notes())
        self._delivered_refs.update(item["detail_ref"] for item in projected if "detail_ref" in item)
        return projected

    def read_recalled_detail(self, detail_ref, *, offset=0, max_chars=800):
        if not isinstance(detail_ref, str) or detail_ref not in self._delivered_refs:
            raise StoreNotFoundError("本轮未召回该记忆引用")
        if self._remaining_chars == 0:
            raise ValueError("本轮记忆详情读取额度已用完")
        if type(max_chars) is not int or not 1 <= max_chars <= 2000:
            raise ValueError("记忆分页范围无效")
        # An edit, expiry or withdrawal after recall must invalidate a detail read.
        page = self._detail_reader(detail_ref, offset=offset, max_chars=min(max_chars, self._remaining_chars))
        self._remaining_chars -= len(page["text"])
        return page


class _TurnSessions:
    """Hermes SessionPort restricted to one stable session for the entire turn."""
    def __init__(self, session_id, state):
        self.id = session_id
        self.record = _record(state)
        self.dirty = False
        self.deleted = False

    def get(self, session_id):
        if session_id != self.id:
            raise StoreNotFoundError("会话不存在")
        return self.record

    def create(self, session_id, *, model_ref, system_prompt, tool_names, tool_schemas):
        if self.get(session_id) is not None:
            raise StoreConflictError("会话已经存在")
        self.record = SessionRecord(session_id, model_ref, system_prompt, sorted(set(tool_names)), list(tool_schemas), 0, [])
        self.dirty, self.deleted = True, False
        return self.record

    def get_or_create(self, session_id, **options):
        return self.get(session_id) or self.create(session_id, **options)

    def save(self, record, *, messages, turn_count, usage=None):
        if self.get(record.session_id) is None:
            raise StoreNotFoundError("会话不存在")
        record.messages = list(messages)
        record.turn_count = turn_count
        if usage is not None:
            record.usage = usage
        self.record = record
        self.dirty = True

    def switch_model(self, session_id, model_ref):
        record = self.get(session_id)
        if record is None:
            raise StoreNotFoundError("会话不存在")
        record.model_ref = model_ref
        self.dirty = True

    def delete(self, session_id):
        if self.get(session_id) is None:
            return False
        self.record = None
        self.dirty = self.deleted = True
        return True


class TurnHandle:
    def __init__(self, session_id, state, turns, own_memories, load_notes, detail_reader, *, scope):
        self._scope = scope
        self.session_id = session_id
        self.sessions = _TurnSessions(session_id, state)
        self.memory = _TurnMemory(load_notes, detail_reader)
        self._own_memories = own_memories
        self.turns = list(turns)
        self.tool_receipts = []
        self._response = None
        self._new_turns = []
        self._new_memories = []

    @property
    def scope(self):
        return self._scope

    def record_turn(self, question, answer):
        entry = {"question": question, "answer": answer}
        if self.tool_receipts:
            entry["tool_receipts"] = list(self.tool_receipts)
        self.turns.append(entry)
        self._new_turns.append(entry)

    def remember(self, text):
        text = memory.validate_memory_text(text)
        key = memory.conclusion_key(self.session_id, text)
        for existing in [*self._new_memories, *self._own_memories]:
            if (existing["session_id"] == self.session_id and memory.is_recallable(existing)
                    and memory.normalize_assertion(existing["text"])
                    and memory.conclusion_key(self.session_id, existing["text"]) == key):
                return dict(existing)
        entry = {"id": str(uuid4()), "text": text, "session_id": self.session_id, "updated_at": _now(),
                 "revision": 1, "lifecycle": "active", "expires_at": None}
        entry["detail_ref"] = memory.evidence_ref(entry)
        self._new_memories.append(entry)
        return dict(entry)


class AssistantStore:
    """Scoped conversations, explicit memories and atomic revision-checked turn commits."""
    def __init__(self, url, *, request_lease_seconds=180):
        if not isinstance(request_lease_seconds, int) or request_lease_seconds <= 0:
            raise ValueError("请求租约时长必须是正整数秒")
        self.request_lease_seconds = request_lease_seconds
        address = make_url(url)
        dialect = address.get_backend_name()
        if address.drivername in {"postgres", "postgresql"}:
            address = address.set(drivername="postgresql+psycopg")
            dialect = "postgresql"
        if dialect not in {"postgresql", "sqlite"}:
            raise ValueError("助手存储支持 PostgreSQL 或 SQLite")
        options = {}
        if dialect == "sqlite":
            options["connect_args"] = {"check_same_thread": False, "timeout": 10}
            if address.database in (None, "", ":memory:"):
                options["poolclass"] = StaticPool
        self.engine = create_engine(address, **options)
        self._active = set()
        self._mutex = Lock()
        self._sqlite_lock = Lock() if dialect == "sqlite" else None
        if dialect == "sqlite":
            @event.listens_for(self.engine, "connect")
            def sqlite_foreign_keys(connection, _):
                connection.execute("PRAGMA foreign_keys=ON")
        with self.engine.begin() as connection:
            if dialect == "postgresql":
                # Serialize create_all checks when independent workers start together.
                connection.exec_driver_sql("SELECT pg_advisory_xact_lock(83070621934)")
            else:
                connection.exec_driver_sql("BEGIN IMMEDIATE")
            _Base.metadata.create_all(connection)
            session_journal.metadata.create_all(connection)

    @contextmanager
    def _database(self, *, write=False):
        # StaticPool shares the in-memory sqlite connection across request threads.
        if self._sqlite_lock:
            self._sqlite_lock.acquire()
        try:
            with Session(self.engine) as db, db.begin():
                if write and self._sqlite_lock:
                    db.connection().exec_driver_sql("BEGIN IMMEDIATE")
                yield db
        finally:
            if self._sqlite_lock:
                self._sqlite_lock.release()

    @staticmethod
    def _session(db, scope, session_id, *, lock=False):
        query = select(_Conversation).where(_Conversation.id == session_id, _Conversation.scope == scope)
        row = db.scalar(query.with_for_update() if lock else query)
        if row is None:
            raise StoreNotFoundError("会话不存在")
        return row

    @staticmethod
    def _memories(db, scope, session_id=None, *, memory_id=None, include_inactive=False):
        versions = aliased(_MemoryRevision)
        latest = select(func.max(versions.revision)).where(versions.memory_id == _Memory.id).scalar_subquery()
        query = (select(_Memory.id, _Memory.session_id, _Memory.text, _Memory.updated_at,
                        _MemoryRevision.revision, _MemoryRevision.lifecycle, _MemoryRevision.expires_at,
                        _MemoryRevision.checksum)
                 .join(_Conversation, _Conversation.id == _Memory.session_id)
                 .outerjoin(_MemoryRevision, and_(_MemoryRevision.memory_id == _Memory.id,
                                                  _MemoryRevision.revision == latest))
                 .where(_Conversation.scope == scope))
        if session_id is not None:
            query = query.where(_Memory.session_id == session_id)
        if memory_id is not None:
            query = query.where(_Memory.id == memory_id)
        result = []
        for row in db.execute(query.order_by(_Memory.updated_at.desc(), _Memory.id)).mappings():
            # Notes predating revision support form revision 1 with no schema/data rewrite.
            note = {**row, "revision": row["revision"] or 1, "lifecycle": row["lifecycle"] or "active"}
            recorded_checksum = note.pop("checksum")
            if recorded_checksum and recorded_checksum != memory.checksum(note["text"]):
                note["lifecycle"] = "invalid"
            if memory.is_recallable(note):
                note["detail_ref"] = memory.evidence_ref(note)
            elif not include_inactive:
                continue
            elif note["lifecycle"] == "active":
                note["lifecycle"] = "expired"
            result.append(note)
        return result

    @contextmanager
    def turn(self, scope: str, session_id: str | None = None, *, _claim=None) -> Iterator[TurnHandle]:
        if not isinstance(scope, str) or not scope.strip() or len(scope) > 256:
            raise ValueError("会话范围无效")
        identity = _claim.session_id if _claim else (session_id or str(uuid4()))
        with self._mutex:
            key = (scope, identity)
            if key in self._active:
                raise StoreConflictError("该会话正在处理上一条消息")
            self._active.add(key)
        try:
            with self._database() as db:
                row = self._session(db, scope, identity) if session_id is not None else None
                revision = row.revision if row else None
                own_memories = self._memories(db, scope, identity) if row is not None else []
                handle = TurnHandle(identity, row.state if row else None, row.turns if row else [], own_memories,
                                    lambda: self.list_memories(scope), lambda ref, **page: self.read_memory_detail(scope, ref, **page),
                                    scope=scope)
            yield handle
            if _claim or handle.sessions.dirty or handle._new_turns or handle._new_memories:
                self._commit(scope, revision, handle, _claim)
        finally:
            with self._mutex:
                self._active.discard(key)

    def run_turn(self, scope, session_id=None, *, request_id=None, request, invoke):
        """Run one turn; a retry with the same scope, request ID and input replays its accepted response.

        A worker crash leaves a time-limited claim. After takeover the original owner cannot commit.
        An interrupted model call or external tool can be reissued; tools with side effects require
        their own idempotency keys. The host must retain the original request ID on uncertain retries.
        """
        if not isinstance(scope, str) or not scope.strip() or len(scope) > 256:
            raise ValueError("会话范围无效")
        identity = str(uuid4()) if request_id is None else request_id
        with self._database(write=True) as db:
            if session_id is not None:
                self._session(db, scope, session_id, lock=True)
            claim, accepted = session_journal.claim_request(
                db, scope, session_id, identity, request, self.request_lease_seconds)
        if accepted is not None:
            return accepted
        try:
            with self.turn(scope, session_id, _claim=claim) as handle:
                response = {**invoke(handle), "session_id": handle.session_id}
                if handle.tool_receipts:
                    response["tool_receipts"] = list(handle.tool_receipts)
                handle._response = response
            return response
        except BaseException:
            with self._database(write=True) as db:
                session_journal.release_request(db, claim)
            raise

    def _commit(self, scope, revision, handle, claim=None):
        # Other workers may finish or forget the session during the model call.
        # Every side effect commits only if the original revision still matches.
        identity = handle.session_id
        record = handle.sessions.record
        values = {"state": asdict(record) if record else None, "turns": handle.turns,
                  "turn_count": record.turn_count if record else len(handle.turns), "updated_at": _now(),
                  "revision": (revision or 0) + 1}
        with self._database(write=True) as db:
            if claim:
                if revision is not None:
                    self._session(db, scope, identity, lock=True)
                if handle.sessions.deleted:
                    raise StoreConflictError("已删除的会话不能接受新回合")
                session_journal.finish_request(db, claim, handle._response)
            if revision is None:
                if handle.sessions.deleted:
                    return
                db.execute(insert(_Conversation).values(id=identity, scope=scope, **values))
            else:
                change = delete(_Conversation) if handle.sessions.deleted else update(_Conversation).values(**values)
                changed = db.execute(change.where(_Conversation.id == identity, _Conversation.scope == scope,
                                                  _Conversation.revision == revision))
                if changed.rowcount != 1:
                    raise StoreConflictError("会话已被修改或删除，请刷新后重试")
            if not handle.sessions.deleted and handle._new_memories:
                db.execute(insert(_Memory), [
                    {k: entry[k] for k in ("id", "text", "session_id", "updated_at")} for entry in handle._new_memories])
                db.execute(insert(_MemoryRevision), [_revision_values(entry, "remember") for entry in handle._new_memories])
            if handle.sessions.deleted:
                session_journal.forget_session_requests(db, scope, identity)

    def list_sessions(self, scope):
        with self._database() as db:
            query = (select(_Conversation.id.label("session_id"), _Conversation.turn_count, _Conversation.updated_at)
                     .where(_Conversation.scope == scope).order_by(_Conversation.updated_at.desc(), _Conversation.id))
            return [dict(row) for row in db.execute(query).mappings()]

    def history(self, scope, session_id):
        with self._database() as db:
            row = self._session(db, scope, session_id)
            return {"session_id": row.id, "turn_count": row.turn_count, "updated_at": row.updated_at,
                    "turns": row.turns, "memories": self._memories(db, scope, session_id)}

    def forget(self, scope, session_id):
        with self._database(write=True) as db:
            result = db.execute(delete(_Conversation).where(_Conversation.id == session_id, _Conversation.scope == scope))
            if result.rowcount != 1:
                raise StoreNotFoundError("会话不存在")
            session_journal.forget_session_requests(db, scope, session_id)

    def remember(self, scope, session_id, text):
        with self.turn(scope, session_id) as handle:
            return handle.remember(text)

    def list_memories(self, scope, *, include_inactive=False):
        with self._database() as db:
            return self._memories(db, scope, include_inactive=include_inactive)

    def _change_memory(self, scope, memory_id, action, expected_revision=None, *, text=None, expires_at=None):
        with self._database(write=True) as db:
            owner = db.scalar(select(_Conversation).join(_Memory).where(
                _Conversation.scope == scope, _Memory.id == memory_id).with_for_update(of=_Conversation))
            if owner is None:
                raise StoreNotFoundError("记忆不存在")
            notes = self._memories(db, scope, owner.id, include_inactive=True)
            previous = next((row for row in notes if row["id"] == memory_id), None)
            if previous is None:
                raise StoreNotFoundError("记忆不存在")
            if expected_revision is not None and expected_revision != previous["revision"]:
                raise StoreConflictError("记忆已被修改，请重新读取后重试")
            owner.revision += 1
            if action == "forget":
                db.execute(delete(_Memory).where(_Memory.id == memory_id))
                return
            if action == "revise":
                key = memory.conclusion_key(owner.id, text)
                if any(row["id"] != memory_id and memory.is_recallable(row) and memory.normalize_assertion(row["text"]) and
                       memory.conclusion_key(owner.id, row["text"]) == key for row in notes):
                    raise StoreConflictError("本会话已存在这条记忆")
                lifecycle, expires_at = previous["lifecycle"], previous["expires_at"]
            else:
                lifecycle, expires_at = memory.lifecycle_change(previous, action, expires_at)
                text = previous["text"]
            if previous["revision"] == 1 and db.get(_MemoryRevision, (memory_id, 1)) is None:
                db.execute(insert(_MemoryRevision).values(**_revision_values(previous, "remember")))
            note = {**previous, "text": text, "revision": previous["revision"] + 1,
                    "lifecycle": lifecycle, "expires_at": expires_at, "updated_at": _now()}
            db.execute(update(_Memory).where(_Memory.id == memory_id).values(text=text, updated_at=note["updated_at"]))
            db.execute(insert(_MemoryRevision).values(**_revision_values(note, action)))
            note.pop("detail_ref", None)
            if memory.is_recallable(note):
                note["detail_ref"] = memory.evidence_ref(note)
            return note

    def update_memory(self, scope, memory_id, text, *, expected_revision=None):
        return self._change_memory(scope, memory_id, "revise", expected_revision, text=memory.validate_memory_text(text))

    def change_memory_lifecycle(self, scope, memory_id, action, *, expected_revision, expires_at=None):
        if action not in {"archive", "activate", "expire", "set_expiry", "refute"}:
            raise ValueError("未知记忆生命周期操作")
        if type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("请提供正整数记忆修订号")
        return self._change_memory(scope, memory_id, action, expected_revision, expires_at=expires_at)

    def forget_memory(self, scope, memory_id):
        self._change_memory(scope, memory_id, "forget")

    def read_memory_detail(self, scope, detail_ref, *, offset=0, max_chars=800):
        if not isinstance(detail_ref, str) or len(detail_ref) > 200 or not detail_ref.startswith("agent-memory:"):
            raise StoreNotFoundError("记忆引用无效")
        memory_id = detail_ref.removeprefix("agent-memory:").partition("@")[0]
        with self._database() as db:
            notes = self._memories(db, scope, memory_id=memory_id)
            return memory.detail_page(notes, detail_ref, offset=offset, max_chars=max_chars)

    def memory_audit(self, scope, memory_id):
        with self._database() as db:
            notes = self._memories(db, scope, memory_id=memory_id, include_inactive=True)
            if not notes:
                raise StoreNotFoundError("记忆不存在")
            events = db.execute(select(_MemoryRevision.__table__).where(_MemoryRevision.memory_id == memory_id)
                                .order_by(_MemoryRevision.revision)).mappings()
            return [dict(event) for event in events] or [_revision_values(notes[0], "remember")]

    def close(self):
        self.engine.dispose()
